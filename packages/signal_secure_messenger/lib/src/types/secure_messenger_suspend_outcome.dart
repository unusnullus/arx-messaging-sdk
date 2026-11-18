import 'package:comm_pipe/comm_pipe.dart';

/// Combined pause-edge outcome from the pipe and every live `signal_keys.db`
/// handle. Key-store fields cannot live on [CommPipeSuspendOutcome] — comm_pipe
/// does not know about Signal keys.
class SecureMessengerSuspendOutcome {
  final CommPipeSuspendOutcome pipe;
  final bool keyDbDrained;
  final int keyDbDrainMs;
  final bool keyDbCheckpointed;

  const SecureMessengerSuspendOutcome({
    required this.pipe,
    required this.keyDbDrained,
    required this.keyDbDrainMs,
    required this.keyDbCheckpointed,
  });
}
