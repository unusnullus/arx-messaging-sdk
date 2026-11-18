import '../pipe_factory.dart';

typedef PipeBootstrapFactory = Future<PipeBootstrap> Function(CommPipeConfig config, {MutableAuthToken? authToken});
