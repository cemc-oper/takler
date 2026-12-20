"""Separate gRPC servicer because the query service also has GetCapabilities."""

from ..protocol import takler_pb2_grpc, recovery_adapter


class RecoveryRPC(takler_pb2_grpc.TaklerRecoveryServicer):
    def __init__(self, service):
        self.service = service

    async def _call(self, request, context, name):
        reply = await self.service.dispatch(request.json, name, context.peer())
        return recovery_adapter.to_pb2(reply)

    async def GetCapabilities(self, request, context):
        return await self._call(request, context, "capabilities")

    async def Inspect(self, request, context):
        return await self._call(request, context, "inspect")

    async def Resolve(self, request, context):
        return await self._call(request, context, "resolve")

    async def Confirm(self, request, context):
        return await self._call(request, context, "confirm")

    async def Cancel(self, request, context):
        return await self._call(request, context, "cancel")

    async def GetOperation(self, request, context):
        return await self._call(request, context, "operation")
