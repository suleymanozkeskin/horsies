//! Catalog import workflow scenario.

use crate::workflows::catalog_import::CatalogImport;

use super::{
    bullet, heading, load_catalog, prepare_database, register_runtime, say, start_workflow,
    ScenarioResult,
};
use perennial::Graph;

pub async fn run() -> ScenarioResult<()> {
    heading("Acme Clothing — bulk import");
    let (settings, store) = prepare_database().await?;
    let _catalog = load_catalog(&store).await?;
    let app = register_runtime(settings.sqlx_url())?;
    let workflow_id = start_workflow(&app, CatalogImport::call(())).await?;
    bullet(format!("catalog import workflow: {workflow_id}"));
    say(format!(
        "catalog rows available: {}",
        store
            .list_catalog()
            .await
            .map_err(|error| error.to_string())?
            .len()
    ));
    store.close().await;
    app.close().await;
    Ok(())
}
