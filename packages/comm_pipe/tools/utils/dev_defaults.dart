// Local-only defaults for standalone SDK CLI tools.
// Supply deployment endpoints and credentials explicitly; none are distributed.

const String kDefaultBaseUrl = 'http://127.0.0.1:8080/api';

const String kDefaultOutboundEndpoint = 'http://127.0.0.1:8080/api/v3/batch';

const String kDefaultPusherHost = '127.0.0.1';

const String kDefaultPusherScheme = 'ws';

const int kDefaultPusherPort = 8080;

const String kDefaultPusherKey = '';

const String kDefaultPusherAuthEndpoint = 'http://127.0.0.1:8080/api/v3/pusher-auth';

const String kDefaultApiUserAgentPrefix = 'arx-messaging-sdk';

const String kDefaultAppVersion = '0.0.0';

const String kDefaultBuildNumber = '0';

const String kDefaultMtlsSecret = '';

const int kDefaultActivityTimeoutMs = 10000;

const int kDefaultPongTimeoutMs = 5000;

const int kDefaultConnectionTimeoutSeconds = 20;

const int kDefaultAckTimeoutSeconds = 120;

const int kDefaultReceiveTimeoutSeconds = 120;
