use proc_macro::TokenStream;

/// Derive macro for defining Tidal jobs.
///
/// # Example
///
/// ```ignore
/// #[derive(Job, Serialize, Deserialize)]
/// #[job(queue = "emails", max_retries = 3)]
/// struct SendEmailJob {
///     to: String,
///     subject: String,
/// }
/// ```
#[proc_macro_derive(Job, attributes(job))]
pub fn derive_job(_input: TokenStream) -> TokenStream {
    // Implementation will be added when macro logic is built.
    TokenStream::new()
}
