import 'dart:js_interop';
import 'dart:typed_data';

import '../rust/frb_generated.dart';
import '../web/wasm_api.dart';

Future<void>? _loading;

/// Loads the wasm-bindgen build and installs it behind the FRB-generated API.
///
/// A relative [webModuleUrl] resolves against the page. An absolute one is
/// used as it is, so a runtime with no page (Node, which has no `Uri.base`)
/// can name the module by a `file:` URL; there the `.wasm` cannot be fetched
/// from beside it either, and [webWasmBytes] carries it.
Future<void> init({required String webModuleUrl, Uint8List? webWasmBytes}) => _loading ??= () async {
  final url = Uri.parse(webModuleUrl).hasScheme ? webModuleUrl : Uri.base.resolve(webModuleUrl).toString();
  ArxSignalRust.initMock(api: await loadWasmArxSignalRust(url, wasm: webWasmBytes?.toJS));
}();
