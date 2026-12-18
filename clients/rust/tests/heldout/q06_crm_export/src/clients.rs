use super::domain::ExportReceipt;

#[derive(Debug, Clone)]
pub enum CrmStorageError {
    DatabaseUnavailable(String),
    IoFailure(String),
}

pub struct TempExportHandle {
    pub temp_path: String,
    pub rows_written: u64,
}

pub struct CrmExportClient;

impl CrmExportClient {
    pub fn connect() -> Self {
        Self
    }

    pub async fn create_temp_file(
        &self,
        account_id: &str,
        operation_key: &str,
    ) -> Result<TempExportHandle, CrmStorageError> {
        Ok(TempExportHandle {
            temp_path: format!("/var/tmp/crm-export-{account_id}-{operation_key}.csv"),
            rows_written: 0,
        })
    }

    pub async fn export_page(
        &self,
        handle: &mut TempExportHandle,
        table_name: &str,
        page_index: u32,
    ) -> Result<u64, CrmStorageError> {
        let _ = (table_name, page_index);
        let written = 500;
        handle.rows_written += written;
        Ok(written)
    }

    /// Uploads the finished CSV under the attempt's operation_key alone for idempotency.
    pub async fn publish_export(
        &self,
        account_id: &str,
        handle: &TempExportHandle,
        operation_key: &str,
    ) -> Result<ExportReceipt, CrmStorageError> {
        Ok(ExportReceipt {
            account_id: account_id.to_string(),
            rows_written: handle.rows_written,
            artifact_uri: format!("s3://crm-exports/{account_id}/{operation_key}.csv"),
        })
    }

    pub async fn remove_temp_file(&self, temp_path: &str) {
        let _ = temp_path;
    }
}
