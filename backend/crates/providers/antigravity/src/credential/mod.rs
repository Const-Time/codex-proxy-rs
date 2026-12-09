mod authorization;
pub(crate) mod catalog;
mod documents;
mod failure;
pub(crate) use failure::record_account_failure;
mod model_groups;
pub(crate) mod oauth;
pub(crate) mod quota;
mod refresh;
mod service;

pub(crate) use authorization::AuthorizationService;
use oauth::Material;
pub(crate) use service::CredentialService;
