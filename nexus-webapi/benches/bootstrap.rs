use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use nexus_common::models::bootstrap::{AttachmentFiles, ViewType};
use nexus_common::models::file::FileStore;
use nexus_common::models::notification::NotificationStore;
use nexus_common::models::post::PostStreamStore;
use nexus_common::models::tag::TagStore;
use nexus_common::models::user::{UserStore, UserStreamStore};
use nexus_common::services::BootstrapService;
use nexus_common::utils::test_utils::default_graph_tests;
use setup::run_setup;
use std::time::Duration;
use tokio::runtime::Runtime;

mod setup;

fn bench_bootstrap_user(c: &mut Criterion) {
    println!("***************************************************************");
    println!("Test the performance of retrieving the user’s Bootstrap view upon sign-in");
    println!("***************************************************************");

    run_setup();

    let user_id = "zdbg13k5gh4tfz9qz11quohrxetgqxs7awandu8h57147xddcuhy";
    let rt = Runtime::new().unwrap();
    let bootstrap = BootstrapService::new(
        FileStore::new(rt.block_on(default_graph_tests())),
        NotificationStore::process_wide().unwrap(),
        PostStreamStore::process_wide().unwrap(),
        TagStore::process_wide().unwrap(),
        UserStore::process_wide().unwrap(),
        UserStreamStore::process_wide().unwrap(),
    );

    c.bench_with_input(
        BenchmarkId::new("user_bootstrap_handler", user_id),
        &user_id,
        |b, &id| {
            b.to_async(&rt).iter(|| async {
                let user = bootstrap
                    .get_by_id(id, ViewType::Full, AttachmentFiles::Fetch)
                    .await
                    .unwrap();
                std::hint::black_box(user);
            });
        },
    );
}

fn configure_criterion() -> Criterion {
    Criterion::default()
        .measurement_time(Duration::new(5, 0))
        .sample_size(100)
        .warm_up_time(Duration::new(1, 0))
}

criterion_group! {
    name = benches;
    config = configure_criterion();
    targets = bench_bootstrap_user
}

criterion_main!(benches);
