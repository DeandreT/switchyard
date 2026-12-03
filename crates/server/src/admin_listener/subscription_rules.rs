use admin_api::{
    native_rules::MAX_RULE_RPC_BYTES,
    wire::{
        self,
        subscription_rule_service_server::{
            SubscriptionRuleService, SubscriptionRuleServiceServer,
        },
    },
};
use tonic::{Request, Response, Status};

use super::OwnedRpc;

pub(super) fn service(rpc: OwnedRpc) -> SubscriptionRuleServiceServer<OwnedRpc> {
    SubscriptionRuleServiceServer::new(rpc)
        .max_decoding_message_size(MAX_RULE_RPC_BYTES)
        .max_encoding_message_size(MAX_RULE_RPC_BYTES)
}

#[tonic::async_trait]
impl SubscriptionRuleService for OwnedRpc {
    async fn create_rule(
        &self,
        request: Request<wire::CreateRuleRequest>,
    ) -> Result<Response<wire::RuleMutation>, Status> {
        let rpc = self.rpc.clone();
        self.call(async move { rpc.create_rule(request).await })
            .await
    }
    async fn get_rule(
        &self,
        request: Request<wire::GetRuleRequest>,
    ) -> Result<Response<wire::SubscriptionRule>, Status> {
        let rpc = self.rpc.clone();
        self.call(async move { rpc.get_rule(request).await }).await
    }
    async fn list_rules(
        &self,
        request: Request<wire::ListRulesRequest>,
    ) -> Result<Response<wire::ListRulesResponse>, Status> {
        let rpc = self.rpc.clone();
        self.call(async move { rpc.list_rules(request).await })
            .await
    }
    async fn delete_rule(
        &self,
        request: Request<wire::DeleteRuleRequest>,
    ) -> Result<Response<wire::RuleMutation>, Status> {
        let rpc = self.rpc.clone();
        self.call(async move { rpc.delete_rule(request).await })
            .await
    }
}
