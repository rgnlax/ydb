#pragma once

#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <memory>

namespace NYdb::NBS::NProto {
    class TError;
}

namespace NKikimr::NGRpcService {

    class IRequestOpCtx;
    class IFacilityProvider;

    Ydb::StatusIds::StatusCode NbsErrorToYdbStatus(const NYdb::NBS::NProto::TError& error);

    void DoCreatePartition(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);
    void DoDeletePartition(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);
    void DoResizePartition(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);
    void DoGetLoadActorAdapterActorId(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);
    void DoListPartitions(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);

    void DoWriteBlocks(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);
    void DoReadBlocks(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider&);

} // NKikimr::NGRpcService
