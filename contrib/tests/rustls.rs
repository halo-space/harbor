// Run in a fresh process so another test cannot install a provider first.
#[test]
fn rustls_can_select_a_provider_without_application_setup() {
    let _ = rustls::ClientConfig::builder();
}
