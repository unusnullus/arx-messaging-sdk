import 'dart:io';

import 'package:comm_pipe/comm_pipe.dart' show TokenRegistrationException;

/// Keep response bodies, malformed input and credential-bearing URLs out of CLI errors.
Future<void> runRegistrationCli(Future<void> Function() run, {String? recovery}) async {
  try {
    await run();
    return;
  } on TokenRegistrationException catch (error) {
    final int? status = error.statusCode;
    stderr.writeln(status == null ? 'Registration failed.' : 'Registration failed (HTTP $status).');
  } on FormatException {
    stderr.writeln('Invalid input or response format.');
  } on FileSystemException {
    stderr.writeln('Cannot read or write the account file. Check the path and permissions.');
  } on IOException {
    stderr.writeln('Registration failed. Check the connection and server configuration.');
  } catch (error) {
    stderr.writeln('Registration failed (${error.runtimeType}).');
  }
  if (recovery != null) stderr.writeln(recovery);
  exitCode = 1;
}
