//! A shard takes requests only from nodes of its own build.
mod common;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::{Action, Ticket};
use kix_shared_ces::pieces::ACTION_PIECE;
use kix_shared_ces::wire::{self, Fragment, LoadMode, LoadReq, Work};
use kixdb::K;
use tonic::Code;

#[test]
fn a_shard_refuses_other_builds_and_changes_nothing_for_them() {
    let shards = common::Shards::start(1);
    shards.nodes[0].server.connect_internal().eval("t: ([] v: 1 2 3)").unwrap();
    let rows = K::Table(std::sync::Arc::new(kixdb::Flip::new(vec![], vec![]).unwrap()));
    let load = postcard::to_allocvec(&LoadReq::new("t", LoadMode::Replace, &rows, None)).unwrap();
    let query = postcard::to_allocvec(&Fragment { work: Work::Q("t: 0".into()) }).unwrap();
    shards.runtime.block_on(async {
        let channel = tonic::transport::Channel::from_shared(format!("http://{}", shards.nodes[0].addr)).unwrap().connect().await.unwrap();
        let mut client = FlightServiceClient::new(channel);
        // as earlier versions send them, and as another build does
        for name in [wire::ACTION_LOAD.to_string(), ACTION_PIECE.to_string(), format!("0123456789abcdef/{}", wire::ACTION_LOAD)] {
            let status = client.do_action(Action::new(name, load.clone())).await.unwrap_err();
            assert!(status.code() == Code::FailedPrecondition && status.message().contains(wire::BUILD), "{status}");
        }
        let status = client.do_get(Ticket::new(query)).await.unwrap_err();
        assert!(status.code() == Code::FailedPrecondition && status.message().contains("an earlier version"), "{status}");
    });
    assert_eq!(shards.nodes[0].server.connect_internal().eval("t`v").unwrap().to_string(), "1 2 3");
}
