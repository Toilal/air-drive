//! The id of the synced folder on Drive.

use tokio::sync::OnceCell;

use crate::drive::http::DriveHttp;
use crate::drive::metadata::{self, ROOT_PLACEHOLDER};
use crate::error::Result;
use crate::state::{Db, mapping};

/// The synced folder on Drive. "My Drive" can be known by its alias only
/// ([`ROOT_PLACEHOLDER`]), until Drive tells the id behind it.
#[derive(Debug)]
pub struct RemoteRoot {
    id: OnceCell<String>,
}

impl RemoteRoot {
    /// `stored_id` is the one of the mapping, alias included.
    pub fn new(stored_id: String) -> Self {
        let known = (stored_id != ROOT_PLACEHOLDER).then_some(stored_id);
        Self {
            id: OnceCell::new_with(known),
        }
    }

    /// The id that the files of the folder have as their parent, never the alias. As long
    /// as it is not known, Drive is asked for it; it is then stored in the mapping.
    pub async fn id(&self, http: &DriveHttp, db: &Db) -> Result<&str> {
        let ask = || async {
            let id = metadata::get_file(http, ROOT_PLACEHOLDER).await?.id;
            let stored =
                mapping::update_remote_folder_id(db.connection(), ROOT_PLACEHOLDER, &id).await;
            if let Err(e) = stored {
                tracing::warn!(error = %e, "failed to store the id of My Drive");
            }
            Ok(id)
        };
        self.id.get_or_try_init(ask).await.map(String::as_str)
    }
}
