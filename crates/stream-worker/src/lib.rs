//! Background worker pipeline and HTTP webhook delivery for `stream-worker`.

pub mod webhook;

pub use webhook::HttpWebhookNotifier;
