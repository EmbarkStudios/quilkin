//! Subscription metrics. A separate test binary, as the metrics are process global.

use corrosion::pubsub;
use corrosion_tests::TestSubsDb;

/// The value of `name` for the `servers` query, and `reason` if `Some`.
fn metric(name: &str, reason: Option<&str>) -> i64 {
    let families = corrosion_tests::metrics_registry().gather();
    let Some(family) = families.iter().find(|f| f.name() == name) else {
        return 0;
    };

    family
        .get_metric()
        .iter()
        .filter(|m| {
            m.get_label().iter().all(|l| match l.name() {
                "query" => l.value() == "servers",
                "reason" => Some(l.value()) == reason,
                _ => false,
            })
        })
        // The unset metric type reads as 0
        .map(|m| (m.get_gauge().get_value() + m.get_counter().get_value()) as i64)
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn track_subscription_lifetimes() {
    let db = TestSubsDb::new(corrosion::schema::SCHEMA, "sub_metrics").await;
    let ctx = db.pubsub_ctx();

    let first = ctx
        .subscribe(pubsub::SubParamsv1::new(pubsub::SERVER_QUERY))
        .await
        .unwrap();
    let second = ctx
        .subscribe(pubsub::SubParamsv1::new(pubsub::SERVER_QUERY))
        .await
        .unwrap();

    assert_eq!(metric("corrosion_sub_matchers", None), 1);
    assert_eq!(metric("corrosion_sub_subscribers", None), 2);

    drop(first);
    assert_eq!(metric("corrosion_sub_matchers", None), 1);
    assert_eq!(metric("corrosion_sub_subscribers", None), 1);

    drop(second);
    assert_eq!(metric("corrosion_sub_matchers", None), 0);
    assert_eq!(metric("corrosion_sub_subscribers", None), 0);

    // Recorded asynchronously by the forwarding tasks
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while metric("corrosion_sub_ended", Some("subscriber_left")) < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected 2 subscriber_left ends");
}
