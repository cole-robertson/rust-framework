use std::sync::atomic::{AtomicUsize, Ordering};

use laravel::Application;
use laravel::config::Env;
use laravel::config::session::Driver;
use laravel::container::Registrar;
use laravel::context::Context;
use laravel::crypt::{Cipher, Encrypter};
use laravel::foundation::ServiceProvider;
use laravel::http::Json;
use laravel::routing::Router;
use laravel::testing::MakesHttpRequests;
use serde_json::{Value, json};

#[derive(Default)]
struct Teams {
    lookups: AtomicUsize,
}

impl Teams {
    async fn name(&self, id: u64) -> String {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        format!("Team {id}")
    }
}

struct TeamsProvider;

impl ServiceProvider for TeamsProvider {
    fn register(&self, app: &mut Registrar) {
        app.instance(Teams::default());
    }
}

async fn current_team() -> String {
    laravel::once(|| async { laravel::resolve::<Teams>().await.unwrap().name(1).await }).await
}

async fn team(id: u64) -> String {
    laravel::once_for(id, |id| async move {
        laravel::resolve::<Teams>().await.unwrap().name(id).await
    })
    .await
}

async fn lookups() -> usize {
    laravel::resolve::<Teams>()
        .await
        .unwrap()
        .lookups
        .load(Ordering::SeqCst)
}

async fn teams() -> Json<Value> {
    let before = lookups().await;
    let (first, second) = tokio::join!(current_team(), current_team());
    let others = [team(2).await, team(3).await, team(2).await];

    Json(json!({
        "teams": [first, second, current_team().await],
        "others": others,
        "lookups": lookups().await - before,
    }))
}

async fn spawned() -> laravel::Result<String> {
    let context = Context::current().expect("handling a request");

    let url = tokio::spawn(context.scope(async { laravel::url::route(teams, ()) }))
        .await
        .expect("the task ran")?;

    Ok(url)
}

fn app() -> Application {
    app_with(Env::from_process())
}

fn app_with(env: Env) -> Application {
    Application::configure()
        .replace_env(env)
        .with_config(|config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.session.driver = Driver::Memory;
        })
        .with_providers(|providers| {
            providers.add(TeamsProvider);
        })
        .with_routing(|routing, _| {
            routing.web(|route: &mut Router| {
                route.get("/teams", teams);
                route.get("/spawned", spawned);
                route.get("/unscoped", || async {
                    tokio::spawn(async { laravel::url::to("/") }).await.unwrap()
                });
            });
        })
        .create()
}

#[tokio::test]
async fn once_computes_a_value_once_per_request_and_key() {
    app().get("/teams").await.assert_json(json!({
        "teams": ["Team 1", "Team 1", "Team 1"],
        "others": ["Team 2", "Team 3", "Team 2"],
        "lookups": 3,
    }));
}

#[tokio::test]
async fn once_computes_again_for_the_next_request() {
    let app = app();

    app.get("/teams").await.assert_json_path("lookups", 3);
    app.get("/teams").await.assert_json_path("lookups", 3);
}

#[tokio::test]
async fn spawned_tasks_take_the_context_along() {
    app().get("/spawned").await.assert_see("http://localhost/teams");
}

#[tokio::test]
async fn spawned_tasks_have_no_context_by_default() {
    app().get("/unscoped").await.assert_internal_server_error();
}

fn scoped_app() -> Application {
    app_with(Env::from_iter([("APP_URL", "https://example.com")]))
}

#[tokio::test]
async fn helpers_work_in_an_application_scope() {
    let (team, url) = scoped_app()
        .scope(async || (current_team().await, laravel::url::route(teams, ()).expect("a route")))
        .await;

    assert_eq!(team, "Team 1");
    assert_eq!(url, "https://example.com/teams");
}

#[tokio::test]
async fn once_computes_a_value_once_per_scope() {
    let app = scoped_app();

    let saved = app
        .scope(async || {
            let before = lookups().await;
            let (first, second) = tokio::join!(current_team(), current_team());
            assert_eq!((first.as_str(), second.as_str()), ("Team 1", "Team 1"));
            current_team().await;

            lookups().await - before
        })
        .await;
    let next = app.scope(async || (current_team().await, lookups().await)).await;

    assert_eq!(saved, 1);
    assert_eq!(next, ("Team 1".to_owned(), 2));
}

#[test]
#[should_panic(expected = "`laravel::url::to()` can only be used inside the application")]
fn helpers_need_the_application() {
    let _ = laravel::url::to("/");
}

#[tokio::test]
async fn urls_pass_through_and_lose_trailing_slashes() {
    let app = Application::configure()
        .replace_env(Env::from_iter([("APP_URL", "https://example.com")]))
        .create();

    let urls = app
        .scope(async || {
            [
                laravel::url::to("/"),
                laravel::url::to("/users/"),
                laravel::url::to("users?page=2"),
                laravel::url::to("https://laravel.com/docs"),
                laravel::url::to("mailto:taylor@laravel.com"),
                laravel::url::to("#top"),
            ]
        })
        .await;

    assert_eq!(
        urls,
        [
            "https://example.com",
            "https://example.com/users",
            "https://example.com/users?page=2",
            "https://laravel.com/docs",
            "mailto:taylor@laravel.com",
            "#top",
        ]
    );
}

#[tokio::test]
async fn fork_isolates_once_and_once_for_across_parent_and_siblings() {
    let app = scoped_app();

    let total_lookups = app
        .scope(async || {
            let parent = Context::current().expect("in scope");
            assert_eq!(current_team().await, "Team 1");
            assert_eq!(team(2).await, "Team 2");
            assert_eq!(lookups().await, 2);

            let left = parent.fork();
            let right = parent.fork();

            let (left_result, right_result) = tokio::join!(
                left.scope(async {
                    let (a, b) = tokio::join!(current_team(), current_team());
                    let keyed = [team(2).await, team(2).await];
                    (a, b, keyed)
                }),
                right.scope(async {
                    let (a, b) = tokio::join!(current_team(), current_team());
                    let keyed = [team(2).await, team(2).await];
                    (a, b, keyed)
                }),
            );

            assert_eq!(left_result.0, "Team 1");
            assert_eq!(left_result.1, "Team 1");
            assert_eq!(left_result.2, ["Team 2", "Team 2"]);
            assert_eq!(right_result.0, "Team 1");
            assert_eq!(right_result.1, "Team 1");
            assert_eq!(right_result.2, ["Team 2", "Team 2"]);

            // Parent's memos are still intact...
            assert_eq!(current_team().await, "Team 1");
            assert_eq!(team(2).await, "Team 2");

            lookups().await
        })
        .await;

    assert_eq!(total_lookups, 6);
}

#[tokio::test]
async fn fork_inherits_and_isolates_context_values() {
    let app = scoped_app();

    app.scope(async || {
        laravel::context::add("tenant", "parent");
        laravel::context::add("shared", "keep");
        laravel::context::add_hidden("token", "parent-token");

        let parent = Context::current().expect("in scope");
        let left = parent.fork();
        let right = parent.fork();

        // Mutations on the parent after forking don't appear in existing forks...
        laravel::context::add("after_fork", true);

        let (spawned_in_left, right_tenant) = tokio::join!(
            left.scope(async {
                assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("parent"));
                assert_eq!(laravel::context::get::<String>("shared").as_deref(), Some("keep"));
                assert_eq!(
                    laravel::context::get_hidden::<String>("token").as_deref(),
                    Some("parent-token")
                );
                assert!(!laravel::context::has("after_fork"));

                laravel::context::add("tenant", "acme");
                laravel::context::forget("shared");
                laravel::context::add_hidden("token", "acme-token");
                tokio::task::yield_now().await;

                laravel::task::spawn(async {
                    (
                        laravel::context::get::<String>("tenant"),
                        laravel::context::has("shared"),
                        laravel::context::get_hidden::<String>("token"),
                        laravel::context::has("after_fork"),
                    )
                })
                .await
                .expect("spawned task completed")
            }),
            right.scope(async {
                tokio::task::yield_now().await;

                assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("parent"));
                assert_eq!(laravel::context::get::<String>("shared").as_deref(), Some("keep"));
                assert_eq!(
                    laravel::context::get_hidden::<String>("token").as_deref(),
                    Some("parent-token")
                );
                assert!(!laravel::context::has("after_fork"));

                laravel::context::add("tenant", "globex");
                laravel::context::forget_hidden("token");
                assert_eq!(laravel::context::get_hidden::<String>("token"), None);

                laravel::context::get::<String>("tenant")
            }),
        );

        assert_eq!(
            spawned_in_left,
            (Some("acme".to_owned()), false, Some("acme-token".to_owned()), false)
        );
        assert_eq!(right_tenant.as_deref(), Some("globex"));

        // Parent values remain untouched by the forks...
        assert_eq!(laravel::context::get::<String>("tenant").as_deref(), Some("parent"));
        assert_eq!(laravel::context::get::<String>("shared").as_deref(), Some("keep"));
        assert_eq!(
            laravel::context::get_hidden::<String>("token").as_deref(),
            Some("parent-token")
        );
        assert_eq!(laravel::context::get::<bool>("after_fork"), Some(true));
    })
    .await;
}

#[tokio::test]
async fn fork_preserves_request_state_and_error_reporting() {
    use std::sync::{Arc, Mutex};

    type Reported = Arc<Mutex<Vec<(String, Option<String>)>>>;

    let reported = Reported::default();
    let captured = Arc::clone(&reported);

    let app = Application::configure()
        .replace_env(Env::from_iter([("APP_URL", "https://fallback.example.com")]))
        .with_config(|config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.session.driver = Driver::Memory;
        })
        .with_providers(|providers| {
            providers.add(TeamsProvider);
        })
        .with_routing(|routing, _| {
            routing.web(|route: &mut Router| {
                route.get("/forked", || async {
                    let before = lookups().await;
                    let parent_team = current_team().await;
                    laravel::context::add("tenant", "root");

                    let fork = Context::current().expect("handling a request").fork();
                    let (in_request, url, fork_team) = fork
                        .scope(async {
                            let in_request = Context::current().expect("in fork").is_request();
                            laravel::context::add("tenant", "acme");
                            let url = laravel::url::to("/dashboard");
                            let fork_team = current_team().await;
                            laravel::report(std::io::Error::other("fork failure"));
                            (in_request, url, fork_team)
                        })
                        .await;

                    // Parent's memo and context values are unchanged...
                    assert_eq!(current_team().await, parent_team);

                    Json(json!({
                        "in_request": in_request,
                        "url": url,
                        "fork_team": fork_team,
                        "parent_tenant": laravel::context::get::<String>("tenant"),
                        "lookups": lookups().await - before,
                    }))
                });
            });
        })
        .with_middleware(|middleware, _| {
            middleware.trust_hosts(["acme.example.com"]);
        })
        .with_errors(move |errors, _| {
            errors.report_all(move |error| {
                captured
                    .lock()
                    .unwrap()
                    .push((error.to_string(), laravel::context::get::<String>("tenant")));
            });
        })
        .create();

    app.get("/forked")
        .header("host", "acme.example.com")
        .await
        .assert_ok()
        .assert_reported::<std::io::Error>()
        .assert_json(json!({
            "in_request": true,
            "url": "https://acme.example.com/dashboard",
            "fork_team": "Team 1",
            "parent_tenant": "root",
            "lookups": 2,
        }));

    assert_eq!(
        *reported.lock().unwrap(),
        vec![("fork failure".to_owned(), Some("acme".to_owned()))]
    );
}
