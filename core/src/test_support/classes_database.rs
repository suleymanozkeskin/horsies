//! A database with one retention class of each family and their partitions, prepared once per
//! process. A worker or a harness that registers the same classes finds the partitions made.

use super::{connect, PreparedDatabase, TestDatabase};
use crate::broker::core_rows::StatementLog;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::registries::register_retention_classes_alone;
use crate::history::commands::CoverageOptions;
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind,
};

/// The class of the workflow runs.
pub(crate) const WORKFLOW_CLASS: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Workflow,
    kind: RetentionKind::Period { days: 14 },
};
/// The class of the task runs.
pub(crate) const TASK_CLASS: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Task,
    kind: RetentionKind::Period { days: 14 },
};

static PREPARED_CLASSES_DATABASE: PreparedDatabase<()> = PreparedDatabase::new();

async fn set_up(url: String) {
    let mut client = connect(&url).await;
    register_retention_classes_alone(&mut client, &[WORKFLOW_CLASS, TASK_CLASS])
        .await
        .expect("register the two retention classes");
    let pool = core_pool_for_test_url(&url);
    ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("make the partitions of the retention classes");
    pool.close();
}

/// A new database with [`WORKFLOW_CLASS`] and [`TASK_CLASS`] and their partitions, and with no
/// worker and no definition: each test registers its own.
pub(crate) async fn database_with_classes() -> TestDatabase {
    let (database, ()) = PREPARED_CLASSES_DATABASE.copy(set_up).await;
    database
}
