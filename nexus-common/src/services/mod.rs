//! What a caller asks for that takes several models to answer. A service is built on the stores
//! it reads and owns no data of its own; no model or store depends on one.

mod bootstrap;

pub use bootstrap::{BootstrapService, BOOTSTRAP_HOT_TAGS_LIMIT};
