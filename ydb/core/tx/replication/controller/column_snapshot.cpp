#include "column_snapshot.h"
#include "target_scheme_object_events.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/events/stream.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/simple/session_id.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <util/generic/algorithm.h>
#include <util/generic/map.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NController {

namespace {

constexpr size_t WindowBytes = 4 * 1024 * 1024;
constexpr size_t WindowRows = 16384;

bool IsSupported(const Ydb::Column& column) {
    if (column.name().empty()) {
        return false;
    }
    for (const char symbol : column.name()) {
        if (symbol == '\'' || symbol == '\\' || symbol == '`' || static_cast<unsigned char>(symbol) < 32) {
            return false;
        }
    }
    const auto& type = column.type().has_optional_type() ? column.type().optional_type().item() : column.type();
    return type.has_type_id() || type.has_decimal_type();
}

void AddField(Ydb::TypedValue& list, const Ydb::Column& column) {
    auto& member = *list.mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type()->add_members();
    member.set_name(column.name());
    *member.mutable_type() = column.type();
}

Ydb::Value Project(const Ydb::Value& row, const TVector<int>& indices) {
    Ydb::Value projected;
    for (const auto index : indices) {
        *projected.add_items() = row.items(index);
    }
    return projected;
}

class TColumnWindow {
    struct TEntry {
        TString Value;
        bool Seen = false;
        bool Removed = false;
    };

public:
    TColumnWindow(TVector<TString> primaryKey, TString after)
        : PrimaryKey(std::move(primaryKey))
        , After(std::move(after))
    {}

    void StartScan() {
        Columns.clear();
        Keys.clear();
    }

    bool HasSchema() const {
        return !Columns.empty();
    }

    bool Consume(const Ydb::ResultSet& part, bool source) {
        if (part.truncated() || !part.data().empty()
            || (part.format() != Ydb::ResultSet::FORMAT_VALUE && part.format() != Ydb::ResultSet::FORMAT_UNSPECIFIED))
        {
            return false;
        }
        if (part.columns_size() && !ReadProjection(part)) {
            return false;
        }
        for (const auto& row : part.rows()) {
            if (!HasSchema() || row.items_size() != static_cast<int>(Columns.size())) {
                return false;
            }
            const TString key = Project(row, Keys).SerializeAsString();
            if (key <= After || (Through && key > Through)) {
                continue;
            }

            auto [it, inserted] = Entries.try_emplace(key);
            auto& item = it->second;
            if (inserted) {
                Bytes += key.size();
                item.Removed = !source;
                if (source) {
                    item.Value = Project(row, Columns).SerializeAsString();
                    Bytes += item.Value.size();
                }
            } else if (source || item.Seen) {
                return false;
            } else if (item.Value == Project(row, Columns).SerializeAsString()) {
                Bytes -= item.Value.size();
                item.Value = TString();
            }
            item.Seen = !source;

            while (Entries.size() > 1 && (Bytes > WindowBytes || Entries.size() > WindowRows)) {
                const auto last = std::prev(Entries.end());
                Bytes -= last->first.size() + last->second.Value.size();
                Entries.erase(last);
                Through = Entries.rbegin()->first;
            }
        }
        return true;
    }

    bool Finish() {
        for (const auto& [key, entry] : Entries) {
            if (!entry.Value.empty()) {
                if (!Replace.mutable_value()->add_items()->ParseFromString(entry.Value)) {
                    return false;
                }
            } else if (entry.Removed && !Delete.mutable_value()->add_items()->ParseFromString(key)) {
                return false;
            }
        }
        Entries.clear();
        return true;
    }

    Ydb::TypedValue Replace;
    Ydb::TypedValue Delete;
    TString Through;

private:
    bool ReadProjection(const Ydb::ResultSet& part) {
        TMap<TString, int> byName;
        for (int i = 0; i < part.columns_size(); ++i) {
            const auto& column = part.columns(i);
            if (!IsSupported(column) || !byName.emplace(TString(column.name()), i).second) {
                return false;
            }
        }
        StartScan();
        Ydb::TypedValue rows;
        for (const auto& [_, index] : byName) {
            Columns.push_back(index);
            AddField(rows, part.columns(index));
        }
        Ydb::TypedValue keys;
        for (const auto& name : PrimaryKey) {
            const auto* index = byName.FindPtr(name);
            if (!index) {
                return false;
            }
            Keys.push_back(*index);
            AddField(keys, part.columns(*index));
        }
        if (!Replace.has_type()) {
            Replace = std::move(rows);
            Delete = std::move(keys);
            return true;
        }
        return Replace.type().SerializeAsString() == rows.type().SerializeAsString();
    }

private:
    const TVector<TString> PrimaryKey;
    const TString After;
    TVector<int> Columns;
    TVector<int> Keys;
    TMap<TString, TEntry> Entries;
    size_t Bytes = 0;
};

THolder<NKqp::TEvKqp::TEvQueryRequest> MakeQuery(const TString& database, const TString& path,
        const TPathId& pathId, ui64 schemaVersion, NKikimrKqp::EQueryType type)
{
    auto ev = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
    auto& request = *ev->Record.MutableRequest();
    request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
    request.SetType(type);
    request.SetIsInternalCall(true);
    request.SetDatabase(database);
    auto& expected = *request.MutableExpectedTable();
    expected.MutableTableId()->SetOwnerId(pathId.OwnerId);
    expected.MutableTableId()->SetTableId(pathId.LocalPathId);
    expected.SetTableName(path);
    expected.SetSchemaVersion(schemaVersion);
    return ev;
}

TString QueryError(const NKikimrKqp::TEvQueryResponse& record) {
    return TStringBuilder() << Ydb::StatusIds::StatusCode_Name(record.GetYdbStatus())
        << " " << NYql::IssuesFromMessageAsString(record.GetResponse().GetQueryIssues());
}

struct TEvScanResult: public TEventLocal<TEvScanResult, EventSpaceBegin(TKikimrEvents::ES_PRIVATE)> {
    THolder<TColumnWindow> Window;
    TString Error;
};

class TColumnScan: public TActorBootstrapped<TColumnScan> {
public:
    TColumnScan(const TActorId& parent, const TActorId& proxy, const TString& database, bool source, const TString& path,
            const TPathId& pathId, ui64 schemaVersion, THolder<TColumnWindow> window)
        : Parent(parent)
        , Proxy(proxy)
        , Database(database)
        , Source(source)
        , Path(path)
        , PathId(pathId)
        , SchemaVersion(schemaVersion)
        , Window(std::move(window))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Window->StartScan();
        if (Proxy) {
            Send(Proxy, new TEvYdbProxy::TEvReadColumnSnapshotRequest(Path, std::nullopt));
            return;
        }

        auto ev = MakeQuery(Database, Path, PathId, SchemaVersion, NKikimrKqp::QUERY_TYPE_SQL_SCAN);
        ActorIdToProto(SelfId(), ev->Record.MutableRequestActorId());
        ev->Record.MutableRequest()->SetQuery(MakeColumnSnapshotQuery(Path));
        ev->Record.MutableRequest()->SetTimeoutMs(TDuration::Minutes(5).MilliSeconds());
        Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), ev.Release());
    }

private:
    void Finish(TString error = {}) {
        if (!error && !Window->HasSchema()) {
            error = "Snapshot ended without a result schema";
        }
        if (!error && !Source && !Window->Finish()) {
            error = "Invalid row in snapshot";
        }
        auto result = MakeHolder<TEvScanResult>();
        if (error) {
            result->Error = TStringBuilder() << (Source ? "Source" : "Destination") << " snapshot " << error;
        } else {
            result->Window = std::move(Window);
        }
        Send(Parent, result.Release());
        PassAway();
    }

    void Handle(TEvYdbProxy::TEvReadColumnSnapshotResponse::TPtr& ev) {
        auto& result = ev->Get()->Result;
        if (result.Status != NYdb::EStatus::SUCCESS) {
            return Finish(TStringBuilder() << "read failed with status " << static_cast<int>(result.Status));
        }
        if (result.Rows && !Window->Consume(NYdb::TProtoAccessor::GetProto(*result.Rows), Source)) {
            return Finish("is truncated or has incompatible schema or keys");
        }
        if (!result.Stream) {
            return Finish();
        }
        Send(Proxy, new TEvYdbProxy::TEvReadColumnSnapshotRequest(Path, std::move(result.Stream)));
    }

    void Handle(NKqp::TEvKqpExecuterStreamData::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const bool accepted = !record.GetQueryResultIndex() && Window->Consume(record.GetResultSet(), Source);
        auto ack = MakeHolder<NKqp::TEvKqpExecuterStreamDataAck>(record.GetSeqNo(), record.GetChannelId());
        ack->Record.SetFreeSpace(WindowBytes);
        ack->Record.SetEnough(!accepted);
        Send(ev->Sender, ack.Release());
        if (!accepted) {
            Finish("is truncated or has incompatible schema or keys");
        }
    }

    void Handle(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev) {
        Finish(TStringBuilder() << "scan aborted with status " << static_cast<int>(ev->Get()->Record.GetStatusCode()));
    }

    void Handle(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            return Finish(TStringBuilder() << "read failed with status " << QueryError(record));
        }
        const auto& response = record.GetResponse();
        if (response.YdbResultsSize() > 1 || (response.YdbResultsSize() && !Window->Consume(response.GetYdbResults(0), Source))) {
            return Finish("has an invalid trailing result");
        }
        Finish();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvReadColumnSnapshotResponse, Handle);
            hFunc(NKqp::TEvKqpExecuterStreamData, Handle);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, Handle);
            hFunc(NKqp::TEvKqp::TEvQueryResponse, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Parent;
    const TActorId Proxy;
    const TString Database;
    const bool Source;
    const TString Path;
    const TPathId PathId;
    const ui64 SchemaVersion;
    THolder<TColumnWindow> Window;
};

using TEvColumnSession = TEvPrivate::TEvColumnSession;

NKqp::TEvKqp::TEvCloseSessionRequest* CloseSession(const TString& id) {
    auto ev = MakeHolder<NKqp::TEvKqp::TEvCloseSessionRequest>();
    ev->Record.MutableRequest()->SetSessionId(id);
    return ev.Release();
}

class TColumnSessionCloser: public TActorBootstrapped<TColumnSessionCloser> {
public:
    TColumnSessionCloser(const TActorId& controller, ui64 replicationId, ui64 targetId,
            const TPathId& source, const TString& sessionId)
        : Controller(controller)
        , NodeId(NKqp::ValidateSessionId(sessionId))
        , Closed(MakeHolder<TEvColumnSession>(TEvColumnSession::EAction::Closed, replicationId, targetId, source, sessionId))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Close();
    }

private:
    void Close() {
        if (NodeId) {
            const auto proxy = NKqp::MakeKqpProxyID(*NodeId);
            Send(proxy, CloseSession(Closed->SessionId));
            auto probe = MakeHolder<NKqp::TEvKqp::TEvPingSessionRequest>();
            probe->Record.MutableRequest()->SetSessionId(Closed->SessionId);
            Send(proxy, probe.Release());
        }
        Schedule(TDuration::MilliSeconds(DelayMs), new TEvents::TEvWakeup());
        DelayMs = Min(DelayMs * 2, 5000u);
    }

    void Handle(NKqp::TEvKqp::TEvPingSessionResponse::TPtr& ev) {
        if (ev->Get()->Record.GetStatus() == Ydb::StatusIds::BAD_SESSION && NodeId == ev->Sender.NodeId()) {
            Send(Controller, Closed.Release());
            PassAway();
        }
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqp::TEvPingSessionResponse, Handle);
            sFunc(TEvents::TEvWakeup, Close);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Controller;
    const std::optional<ui32> NodeId;
    THolder<TEvColumnSession> Closed;
    ui32 DelayMs = 100;
};

class TColumnSnapshotWorker: public TActorBootstrapped<TColumnSnapshotWorker> {
    enum class EPhase {
        Idle,
        DescribeSource,
        DescribeDestination,
        ReadSource,
        ReadDestination,
        CreateSession,
        SaveSession,
        AttachSession,
        ConfirmSource,
        ConfirmDestination,
        Write,
        DrainSession,
    };

public:
    TColumnSnapshotWorker(const TActorId& controller, const TReplication::TPtr& replication,
            ui64 targetId, const TColumnReplica& table)
        : Controller(controller)
        , Owner(replication)
        , TargetId(targetId)
        , Table(table)
        , Proxy(replication->GetYdbProxy())
        , LocalSource(replication->GetConfig().GetSrcConnectionParams().GetEndpoint().empty())
        , Destination(replication->GetSchemeShardId(), table.DstPathId)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        StartRound();
    }

private:
    TTargetSchemeObjectEvents* GetTarget() const {
        auto* target = dynamic_cast<TTargetSchemeObjectEvents*>(Owner->FindTarget(TargetId));
        return target && target->IsColumnWorker(Table.Source, SelfId()) && Owner->GetYdbProxy() == Proxy ? target : nullptr;
    }

    void StopScan() {
        if (const auto actor = std::exchange(Scanner, {})) {
            Send(actor, new TEvents::TEvPoison());
        }
    }

    void PassAway() override {
        StopScan();
        if (SessionId && Phase != EPhase::DrainSession) {
            Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), CloseSession(SessionId));
        }
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(Destination.OwnerId));
        IActor::PassAway();
    }

    void NextRound(TDuration delay, bool keepSession = false) {
        StopScan();
        Window.Reset();
        if (SessionId && !keepSession) {
            // Attached sessions have no idle timeout. Release the slot before sleeping.
            // Restart lets the controller confirm closure before starting a new worker.
            Phase = EPhase::DrainSession;
            Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), CloseSession(SessionId));
        } else {
            Phase = EPhase::Idle;
        }
        Schedule(delay, new TEvents::TEvWakeup(++Cookie));
    }

    void Retry(const TString& reason) {
        auto* target = GetTarget();
        if (!target) {
            return PassAway();
        }
        target->SetColumnIssue(Table.Source, SelfId(), reason);
        Backoff = Min(Backoff * 2, 30u);
        NextRound(TDuration::Seconds(Backoff));
    }

    void Succeeded() {
        auto* target = GetTarget();
        if (!target) {
            return PassAway();
        }
        After = std::move(Window->Through);
        Backoff = 1;
        if (After) {
            return NextRound(TDuration::MilliSeconds(1), true);
        }
        target->SetColumnIssue(Table.Source, SelfId(), {});
        NextRound(TDuration::Seconds(2));
    }

    void Advance(EPhase phase) {
        Phase = phase;
        const bool scanning = phase == EPhase::ReadSource || phase == EPhase::ReadDestination;
        Schedule(scanning ? TDuration::Seconds(310) : TDuration::Seconds(30), new TEvents::TEvWakeup(++Cookie));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != Cookie) {
            return;
        }
        if (Phase == EPhase::Idle) {
            return StartRound();
        }
        if (Phase == EPhase::SaveSession) {
            return SaveSession();
        }
        if (Phase == EPhase::AttachSession || Phase == EPhase::Write || Phase == EPhase::DrainSession) {
            return Restart();
        }
        Retry("Timed out waiting for a complete snapshot");
    }

    void StartRound() {
        if (!GetTarget()) {
            return PassAway();
        }
        if (!AppData()->FeatureFlags.GetEnableSchemeObjectEvents()) {
            return Retry("Column table data replication is disabled by EnableSchemeObjectEvents");
        }
        if (!Table.CreateTxId || !MakeColumnSnapshotQuery(Table.SrcPath) || !MakeColumnSnapshotQuery(Table.DstPath)) {
            return Retry("Invalid path or generation for column table");
        }
        DescribeSource(EPhase::DescribeSource);
    }

    void DescribeSource(EPhase phase) {
        Advance(phase);
        Send(Proxy, new TEvYdbProxy::TEvDescribePathRequest(Table.SrcPath,
            NYdb::NScheme::TDescribePathSettings().ClientTimeout(TDuration::Seconds(20))), 0, Cookie);
    }

    void Handle(TEvYdbProxy::TEvDescribePathResponse::TPtr& ev) {
        if (ev->Cookie != Cookie || (Phase != EPhase::DescribeSource && Phase != EPhase::ConfirmSource)) {
            return;
        }
        const auto& result = ev->Get()->Result;
        if (!result.IsSuccess()) {
            return Retry(TStringBuilder() << "Cannot describe source, status " << static_cast<int>(result.GetStatus()));
        }
        const auto& entry = result.GetEntry();
        if (!entry.CreatedAt.PlanStep || entry.CreatedAt.TxId != Table.CreateTxId
            || entry.Type != NYdb::NScheme::ESchemeEntryType::ColumnTable)
        {
            return Retry("Source generation changed");
        }
        Advance(Phase == EPhase::ConfirmSource ? EPhase::ConfirmDestination : EPhase::DescribeDestination);
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
            new NSchemeShard::TEvSchemeShard::TEvDescribeScheme(Table.DstPath), Destination.OwnerId, true, Cookie), 0, Cookie);
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (ev->Cookie == Cookie && (Phase == EPhase::DescribeDestination || Phase == EPhase::ConfirmDestination)) {
            Retry("Destination SchemeShard is unavailable");
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (ev->Cookie != Cookie || (Phase != EPhase::DescribeDestination && Phase != EPhase::ConfirmDestination)) {
            return;
        }
        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Retry("Cannot describe destination");
        }
        const auto& description = record.GetPathDescription();
        const auto& self = description.GetSelf();
        if (!description.HasColumnTableDescription() || self.GetPathId() != Destination.LocalPathId
            || self.GetSchemeshardId() != Destination.OwnerId)
        {
            return Retry("Refusing to modify an unowned destination path");
        }
        const auto& schema = description.GetColumnTableDescription().GetSchema();
        const auto version = schema.GetVersion();
        if (Phase == EPhase::ConfirmDestination) {
            if (version != DestinationSchema) {
                After.clear();
                return Retry("Destination schema changed during scan");
            }
            return Write();
        }

        if (DestinationSchema != version) {
            After.clear();
            DestinationSchema = version;
        }
        TVector<TString> primaryKey;
        for (const auto& name : schema.GetKeyColumnNames()) {
            primaryKey.emplace_back(name);
        }
        if (primaryKey.empty()) {
            return Retry("Destination primary key is missing");
        }
        Window = MakeHolder<TColumnWindow>(std::move(primaryKey), After);
        Scan(true);
    }

    void Scan(bool source) {
        Advance(source ? EPhase::ReadSource : EPhase::ReadDestination);
        Scanner = Register(new TColumnScan(SelfId(), source && !LocalSource ? Proxy : TActorId(), Owner->GetDatabase(),
            source, source ? Table.SrcPath : Table.DstPath, source ? Table.Source : Destination,
            source ? 0 : DestinationSchema, std::move(Window)));
    }

    void Handle(TEvScanResult::TPtr& ev) {
        if (ev->Sender != Scanner || !Scanner) {
            return;
        }
        Scanner = {};
        if (ev->Get()->Error) {
            return Retry(ev->Get()->Error);
        }
        Window = std::move(ev->Get()->Window);
        if (Phase == EPhase::ReadSource) {
            return Scan(false);
        }
        if (!Window->Replace.value().items_size() && !Window->Delete.value().items_size()) {
            return Succeeded();
        }
        if (!SessionId) {
            Advance(EPhase::CreateSession);
            auto request = MakeHolder<NKqp::TEvKqp::TEvCreateSessionRequest>();
            request->Record.MutableRequest()->SetDatabase(Owner->GetDatabase());
            request->Record.SetDeadlineUs((TActivationContext::Now() + TDuration::Seconds(20)).MicroSeconds());
            Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), request.Release(), 0, Cookie);
            return;
        }
        DescribeSource(EPhase::ConfirmSource);
    }

    void Handle(NKqp::TEvKqp::TEvCreateSessionResponse::TPtr& ev) {
        if (Phase != EPhase::CreateSession || ev->Cookie != Cookie) {
            return;
        }
        const auto& record = ev->Get()->Record;
        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS
            || NKqp::ValidateSessionId(record.GetResponse().GetSessionId()) != SelfId().NodeId())
        {
            return Retry("Cannot create column snapshot write session");
        }
        SessionId = record.GetResponse().GetSessionId();
        SaveSession();
    }

    void SaveSession() {
        Advance(EPhase::SaveSession);
        Send(Controller, new TEvColumnSession(TEvColumnSession::EAction::Attach,
            Owner->GetId(), TargetId, Table.Source, SessionId), 0, Cookie);
    }

    void Handle(TEvPrivate::TEvColumnSessionSaved::TPtr& ev) {
        if (Phase != EPhase::SaveSession || ev->Sender != Controller || ev->Cookie != Cookie) {
            return;
        }
        // Generic queries require an attached session. Persist its id before taking over its lifetime.
        Advance(EPhase::AttachSession);
        auto attach = MakeHolder<NKqp::TEvKqp::TEvPingSessionRequest>();
        auto& request = *attach->Record.MutableRequest();
        request.SetSessionId(SessionId);
        ActorIdToProto(SelfId(), request.MutableExtSessionCtrlActorId());
        Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), attach.Release(), 0, Cookie);
    }

    void Handle(NKqp::TEvKqp::TEvPingSessionResponse::TPtr& ev) {
        if (Phase != EPhase::AttachSession || ev->Cookie != Cookie) {
            return;
        }
        const auto& record = ev->Get()->Record;
        if (record.GetStatus() != Ydb::StatusIds::SUCCESS
            || record.GetResponse().GetSessionStatus() != Ydb::Table::KeepAliveResult::SESSION_STATUS_READY)
        {
            return Restart();
        }
        DescribeSource(EPhase::ConfirmSource);
    }

    void Handle(NKqp::TEvKqp::TEvCloseSessionResponse::TPtr& ev) {
        if (Phase != EPhase::DrainSession && SessionId && ev->Get()->Record.GetResponse().GetSessionId() == SessionId) {
            Restart();
        }
    }

    void Restart() {
        Send(Controller, new TEvColumnSession(TEvColumnSession::EAction::Restart,
            Owner->GetId(), TargetId, Table.Source, SessionId));
        PassAway();
    }

    void Write() {
        const auto* target = GetTarget();
        if (!target) {
            return PassAway();
        }
        if (!AppData()->FeatureFlags.GetEnableSchemeObjectEvents()
            || Owner->GetState() != TReplication::EState::Ready || Owner->GetDesiredState() != TReplication::EState::Ready
            || Owner->GetConfig().GetConsistencySettings().HasGlobal() || target->GetDstState() != TReplication::EDstState::Ready
            || target->GetStreamState() != TReplication::EStreamState::Ready)
        {
            return NextRound(TDuration::Seconds(2));
        }
        auto ev = MakeQuery(Owner->GetDatabase(), Table.DstPath, Destination, DestinationSchema,
            NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        ActorIdToProto(SelfId(), ev->Record.MutableRequestActorId());
        auto& request = *ev->Record.MutableRequest();
        request.SetSessionId(SessionId);
        request.SetKeepSession(true);
        request.SetTimeoutMs(20000);
        request.MutableTxControl()->set_commit_tx(true);
        request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        TStringBuilder declarations;
        TStringBuilder mutations;
        if (Window->Replace.value().items_size()) {
            declarations << "DECLARE $rows AS " << NYdb::FormatType(NYdb::TType(Window->Replace.type())) << ";\n";
            mutations << "REPLACE INTO `" << Table.DstPath << "` SELECT * FROM AS_TABLE($rows);\n";
            (*request.MutableYdbParameters())["$rows"] = std::move(Window->Replace);
        }
        if (Window->Delete.value().items_size()) {
            declarations << "DECLARE $keys AS " << NYdb::FormatType(NYdb::TType(Window->Delete.type())) << ";\n";
            mutations << "DELETE FROM `" << Table.DstPath << "` ON SELECT * FROM AS_TABLE($keys);\n";
            (*request.MutableYdbParameters())["$keys"] = std::move(Window->Delete);
        }
        request.SetQuery(TStringBuilder() << declarations << mutations);
        Advance(EPhase::Write);
        Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), ev.Release(), 0, Cookie);
    }

    void Handle(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev) {
        if (ev->Cookie == Cookie && Phase == EPhase::Write) {
            Retry(TStringBuilder() << "KQP write aborted with status " << static_cast<int>(ev->Get()->Record.GetStatusCode()));
        }
    }

    void Handle(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev) {
        if (ev->Cookie != Cookie || Phase != EPhase::Write) {
            return;
        }
        const auto& record = ev->Get()->Record;
        if (record.GetYdbStatus() == Ydb::StatusIds::BAD_SESSION || record.GetYdbStatus() == Ydb::StatusIds::SESSION_EXPIRED) {
            return Restart();
        }
        if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            return Retry(TStringBuilder() << "KQP write failed with status " << QueryError(record));
        }
        Succeeded();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribePathResponse, Handle);
            hFunc(TEvScanResult, Handle);
            hFunc(NKqp::TEvKqp::TEvCreateSessionResponse, Handle);
            hFunc(TEvPrivate::TEvColumnSessionSaved, Handle);
            hFunc(NKqp::TEvKqp::TEvPingSessionResponse, Handle);
            hFunc(NKqp::TEvKqp::TEvCloseSessionResponse, Handle);
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
            hFunc(NKqp::TEvKqp::TEvAbortExecution, Handle);
            hFunc(NKqp::TEvKqp::TEvQueryResponse, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    const TActorId Controller;
    const TReplication::TPtr Owner;
    const ui64 TargetId;
    const TColumnReplica Table;
    const TActorId Proxy;
    const bool LocalSource;
    const TPathId Destination;
    EPhase Phase = EPhase::Idle;
    ui64 Cookie = 0;
    ui32 Backoff = 1;
    TActorId Scanner;
    TString SessionId;
    TString After;
    ui64 DestinationSchema = 0;
    THolder<TColumnWindow> Window;
};

}

IActor* CreateColumnSnapshotWorker(const TActorId& controller, const TReplication::TPtr& replication,
        ui64 targetId, const TColumnReplica& table)
{
    return new TColumnSnapshotWorker(controller, replication, targetId, table);
}

IActor* CreateColumnSessionCloser(const TActorId& controller, ui64 replicationId, ui64 targetId,
        const TPathId& source, const TString& sessionId)
{
    return new TColumnSessionCloser(controller, replicationId, targetId, source, sessionId);
}

}
