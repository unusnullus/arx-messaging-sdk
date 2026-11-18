import 'package:comm_pipe/src/time/clock.dart';

class SystemClock implements Clock {
  @override
  Future<DateTime> now() {
    return Future.value(DateTime.timestamp());
  }
}
