/// The request headers as a log line may show them: their NAMES only.
///
/// A header value can be a credential — a bearer, a cookie, a secret or an
/// installation token — and the caller's `headersProvider` decides what goes
/// there, so no value is ever logged. The names still show which headers a
/// request carried.
String headerNamesForLog(Map<String, String> headers) => '[${headers.keys.join(', ')}]';
