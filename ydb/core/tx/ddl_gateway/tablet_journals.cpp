#include "tablet_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/path.h>
#include <ydb/core/tx/ddl_gateway/journal/ddl_intent.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr::NDdlGateway {

using namespace NActors;
using TNavigate = NSchemeCache::TSchemeCacheNavigate;

namespace {

constexpr TDuration SearchRetryDelay = TDuration::Seconds(1);
constexpr TDuration SearchTimeout = TDuration::Seconds(10);
constexpr TStringBuf TopicName = "/scheme_events_gateway";

bool IsRunningDatabase(const TNavigate::TEntry& entry) {
    if (entry.Status != TNavigate::EStatus::Ok || !entry.DomainInfo) {
        return false;
    }
    switch (entry.Kind) {
        case TNavigate::KindExtSubdomain:
            return entry.DomainInfo->Params.HasSchemeShard();
        case TNavigate::KindSubdomain:
            return true;
        default:
            return entry.Path.size() == 1;
    }
}

}

TDdlGateway::EJournalState TDdlGateway::GetJournalState(ui64 schemeShardId) const {
    const auto* journal = SchemeShardIdToJournal.FindPtr(schemeShardId);
    return journal ? journal->State : EJournalState::Closed;
}

std::optional<ui64> TDdlGateway::FindOpenJournal(const TString& database) const {
    const auto journal = FindIf(SchemeShardIdToJournal, [&](const auto& item) {
        return item.second.State == EJournalState::Open && item.second.Database.GetPath() == database;
    });
    return journal != SchemeShardIdToJournal.end() ? std::make_optional(journal->first) : std::nullopt;
}

TVector<TString> TDdlGateway::FindSearchedDatabases(const NKikimrDdlGateway::TEvForwardDdl& ddl) const {
    if (DatabaseToSearch.empty()) {
        return {};
    }
    const auto location = FindDdlLocation(ddl);
    const bool isUnknown = location.Directories.empty() && location.Objects.empty();
    const bool isRootDdl = ddl.GetSchemeShardId() == AppData()->DomainsInfo->GetDomain()->SchemeRoot;
    const auto mayContainDdl = [&](const TString& database) {
        if (SplitPath(database).size() == 1) {
            return isRootDdl;
        }
        const TString prefix = database + "/";
        return isUnknown
            || AnyOf(location.Directories, [&](const TString& directory) {
                return directory == database || directory.StartsWith(prefix);
            })
            || AnyOf(location.Objects, [&](const TString& object) {
                return object.StartsWith(prefix) || (object == database && !isRootDdl);
            });
    };

    TVector<TString> databases;
    for (const auto& [database, _] : DatabaseToSearch) {
        if (mayContainDdl(database)) {
            databases.push_back(database);
        }
    }
    return databases;
}

void TDdlGateway::Handle(TEvDdlJournal::TEvRetrySearch::TPtr& ev) {
    const auto* search = DatabaseToSearch.FindPtr(ev->Get()->Database);
    if (search && search->IsRunning && search->Number == ev->Get()->SearchNumber) {
        StartSearch(ev->Get()->Database);
    }
}

void TDdlGateway::StartSearch(const TString& database) {
    auto& search = DatabaseToSearch.at(database);
    search.IsRunning = true;
    search.Number = ++LastSearchNumber;

    auto navigate = MakeHolder<TNavigate>();
    navigate->Cookie = search.Number;
    auto& entry = navigate->ResultSet.emplace_back();
    entry.Path = SplitPath(database);
    entry.Operation = TNavigate::OpPath;
    entry.RedirectRequired = false;
    entry.SyncVersion = true;
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
    Schedule(SearchTimeout, new TEvDdlJournal::TEvRetrySearch(database, search.Number));
}

void TDdlGateway::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
    const auto& request = *ev->Get()->Request;
    const auto& entry = request.ResultSet.at(0);
    const TString database = CanonizePath(entry.Path);
    const auto* startedSearch = DatabaseToSearch.FindPtr(database);
    if (!startedSearch || startedSearch->Number != request.Cookie) {
        return;
    }

    if (!ApplyDatabaseState(entry, ctx)) {
        Schedule(SearchRetryDelay, new TEvDdlJournal::TEvRetrySearch(database, request.Cookie));
    } else if (auto* search = DatabaseToSearch.FindPtr(database)) {
        search->IsRunning = false;
        search->CompletedNumber = request.Cookie;
    }
    ExecuteDelayedDdls();
}

bool TDdlGateway::ApplyDatabaseState(const TNavigate::TEntry& entry, const TActorContext& ctx) {
    const TString database = CanonizePath(entry.Path);
    const auto search = DatabaseToSearch.find(database);
    if (search == DatabaseToSearch.end()) {
        return true;
    }
    if (IsRunningDatabase(entry)) {
        CloseStaleJournals(database, entry.DomainInfo->ExtractSchemeShard(), ctx);
        return OpenJournal(database, entry, ctx);
    }

    if (!std::exchange(search->second.IsFailureLogged, true)) {
        YDB_LOG_WARN("DdlGateway does not find a journal database",
            {"tabletId", TabletID()},
            {"database", database},
            {"status", TStringBuilder() << entry.Status});
    }
    switch (entry.Status) {
        case TNavigate::EStatus::Ok:
        case TNavigate::EStatus::PathErrorUnknown:
            CloseStaleJournals(database, 0, ctx);
            return true;
        case TNavigate::EStatus::RootUnknown:
            return true;
        default:
            return false;
    }
}

bool TDdlGateway::OpenJournal(const TString& database, const TNavigate::TEntry& entry, const TActorContext& ctx) {
    const ui64 schemeShardId = entry.DomainInfo->ExtractSchemeShard();
    auto& journal = SchemeShardIdToJournal[schemeShardId];
    if (journal.State == EJournalState::Closing || journal.State == EJournalState::Cleaning) {
        return false;
    }
    if (journal.State != EJournalState::Closed) {
        if (journal.Database.GetPath() != database) {
            YDB_LOG_WARN("DdlGateway already records DDLs of this SchemeShard for another database",
                {"tabletId", TabletID()},
                {"schemeShardId", schemeShardId},
                {"database", database},
                {"recordedDatabase", journal.Database.GetPath()});
            DatabaseToSearch.erase(database);
        }
        return true;
    }

    journal.State = EJournalState::Opening;
    journal.Database.SetPath(database);
    entry.DomainInfo->DomainKey.ToProto(journal.Database.MutablePathId());
    ExecuteOpenJournal(schemeShardId, ctx);
    return true;
}

void TDdlGateway::FinishOpenJournal(ui64 schemeShardId) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    const auto& database = journal.Database.GetPath();
    journal.State = EJournalState::Open;
    if (const auto factory = AppData()->SchemeEventsSenderFactory) {
        journal.SchemeEventsSender = Register(factory(TabletID(), schemeShardId, database, database + TopicName));
    }
    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(
        TPathId::FromProto(journal.Database.GetPathId()), schemeShardId));
    DatabaseToSearch.erase(database);
    ExecuteDelayedDdls();
}

void TDdlGateway::StopRecording(ui64 schemeShardId, EJournalState nextState) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    if (std::exchange(journal.State, nextState) == EJournalState::Open) {
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove(schemeShardId));
    }
    if (const auto sender = std::exchange(journal.SchemeEventsSender, {})) {
        Send(sender, new TEvents::TEvPoison());
    }
}

void TDdlGateway::Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev, const TActorContext& ctx) {
    const ui64 schemeShardId = ev->Get()->Key;
    if (GetJournalState(schemeShardId) != EJournalState::Open) {
        return;
    }
    DatabaseToSearch.emplace(SchemeShardIdToJournal.at(schemeShardId).Database.GetPath(), TDatabaseSearch());
    CloseJournal(schemeShardId, ctx);
}

void TDdlGateway::CloseStaleJournals(const TString& database, ui64 schemeShardId, const TActorContext& ctx) {
    TVector<ui64> staleSchemeShardIds;
    for (const auto& [staleSchemeShardId, journal] : SchemeShardIdToJournal) {
        if (staleSchemeShardId != schemeShardId
            && journal.State == EJournalState::Closed
            && journal.Database.GetPath() == database)
        {
            staleSchemeShardIds.push_back(staleSchemeShardId);
        }
    }
    for (const ui64 staleSchemeShardId : staleSchemeShardIds) {
        CloseJournal(staleSchemeShardId, ctx);
    }
}

void TDdlGateway::CloseJournal(ui64 schemeShardId, const TActorContext& ctx) {
    auto& journal = SchemeShardIdToJournal.at(schemeShardId);
    YDB_LOG_NOTICE("DdlGateway closes the journal of a deleted database",
        {"tabletId", TabletID()},
        {"schemeShardId", schemeShardId},
        {"database", journal.Database.GetPath()});
    StopRecording(schemeShardId, EJournalState::Closing);
    journal.WaitingRead = {};
    CancelResync(schemeShardId);
    ExecuteCloseJournal(schemeShardId, CancelDdls(schemeShardId), ctx);
}

TVector<ui64> TDdlGateway::CancelDdls(ui64 schemeShardId) {
    TVector<ui64> waitingTxIds;
    for (const auto& [txId, ddl] : TxIdToWaitingDdl) {
        if (ddl.Intent.GetSchemeShardId() == schemeShardId) {
            waitingTxIds.push_back(txId);
        }
    }
    TVector<ui64> interruptedTxIds;
    for (const auto& [txId, recorder] : TxIdToRecorder) {
        if (recorder.SchemeShardId == schemeShardId) {
            interruptedTxIds.push_back(txId);
        }
    }

    TVector<ui64> readyTxIds;
    const auto cancelInQueue = [&](ui64 txId) {
        if (DdlQueue.Contains(txId)) {
            const auto nextTxIds = DdlQueue.Cancel(txId);
            readyTxIds.insert(readyTxIds.end(), nextTxIds.begin(), nextTxIds.end());
        }
    };
    for (const ui64 txId : waitingTxIds) {
        RejectDdl(TxIdToWaitingDdl.at(txId).Request);
        TxIdToWaitingDdl.erase(txId);
        cancelInQueue(txId);
    }
    for (const ui64 txId : interruptedTxIds) {
        Send(TxIdToRecorder.at(txId).ActorId, new TEvents::TEvPoison());
        TxIdToRecorder.erase(txId);
        cancelInQueue(txId);
    }
    for (const ui64 txId : readyTxIds) {
        if (TxIdToWaitingDdl.contains(txId)) {
            StartRecorder(txId);
        }
    }
    return interruptedTxIds;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
