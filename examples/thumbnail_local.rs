use hydro_deploy::Deployment;
use hydro_lang::deploy::{DockerDeploy, DockerNetwork};
use hydro_examples::thumbnail::{thumbnail_service, Archive, Service, Log, thumbnail_service_small_payload_with_state, thumbnail_service_small_payload};
use hydro_lang::prelude::*;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut args = std::env::args().skip(1);
    let address: std::net::SocketAddr = args
        .next()
        .unwrap_or_else(|| "0.0.0.0:8080".into())
        .parse()
        .expect("address must be IP:port");
    assert!(address.port() > 0, "port must be nonzero");
    assert!(
        args.next().is_none(),
        "usage: thumbnail_local [bind_address]"
    );
    let mut deployment = DockerDeploy::new(
        DockerNetwork::new("hydro-baseline".to_owned()),
    );
    let mut flow = FlowBuilder::new();
    let service = flow.process::<Service>();
    let archive = flow.process::<Archive>();
    let log = flow.process::<Log>();
    thumbnail_service_small_payload_with_state(&service, &archive, &log, address.clone());
    // thumbnail_service(&service, &archive, &log, address);
    let _nodes = flow
        .with_process(&service, deployment.add_localhost_docker(None, vec![]))
        // .with_process(&log, deployment.add_localhost_docker(None, vec![]))
        .deploy(&mut deployment);
    _nodes.get_process(&service).expose_port(8080);
    // _nodes.get_process(&log).expose_port(10_000);

    deployment.provision(&_nodes).await.unwrap();

    println!("Deployment instance completed: {}", deployment.get_deployment_instance());
}
