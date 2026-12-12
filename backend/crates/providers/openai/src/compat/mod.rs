//! OpenAI-owned request capability inspection.
mod chat;
mod search_tools;
pub(crate) use chat::shorten_translated_call_ids;
pub(crate) use search_tools::declares_hosted_search;
