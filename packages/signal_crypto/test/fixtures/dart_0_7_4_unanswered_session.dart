// AM-1809 — records the Dart libsignal client 0.7.4 wrote, frozen as base64
// (the `CypherKey.key` blobs of a real database), from the synthetic state in
// packages/arx_signal_rust/test/fixtures/dart_0_7_4_state.json.
//
// Carol started a session with Bob on Dart and sent him one PreKey message that
// he has not answered: the stored session records no creation time, so Rust
// libsignal will not encrypt on it (SignalSessionInfo.canEncrypt) until Bob's
// reply acknowledges it.

const String kCarolIdentityKeyPair =
    'CiEFDpng+jVOKPFTP2lj8lechfE13iEcChGtTyLbssjS90USIEBRlWQQOtil35lmnKnvOTXa4RuJi62SJCrx+kQu74t5';
const int kCarolRegistrationId = 16247;
const String kCarolSessionWithBob =
    'CvICCAMSIQUOmeD6NU4o8VM/aWPyV5yF8TXeIRwKEa1PItuyyNL3RRohBf+KjWizi+U20992CA5gfkVe+RxP+B20AhhUVbDWXhAG'
    'IiB5/HVtIwa10K9uACPU8Zol7l5CILQi2uJduBUjNK5vUzJrCiEFg3yqNgd0qCsZN66GqdgDHHUhTvAfOnlOnAko7s+2WnwSICAa'
    'jAaF9Uahv238FIGsdOf7Q0IywfI1Gwn5p7/mjUBlGiQIARIgYKYZVxcHwpZ+/PZRxAeDaEPucrNqJK0iPJMIeh0fWh06RwohBcVz'
    'Di4e2iZz1cgZlN0yJNeaQ3WIIr88YhJzFyou3G4WGiISIFNN9bHVjRrjBVi2N2Hhi2cp24xIeBlQpEA6iNp0Ab7CSicIZhIhBRyQ'
    'n9ywCFpsiLFOvgjMYYBxDz6BZCGAxoVJlyPCVYpXGAFQi3tY935qIQUckJ/csAhabIixTr4IzGGAcQ8+gWQhgMaFSZcjwlWKVw==';
const String kBobIdentityKeyPair =
    'CiEF/4qNaLOL5TbT33YIDmB+RV75HE/4HbQCGFRVsNZeEAYSIAjvL+Tmme0ki4OuvBtoT6KLJ4WlKGFH0XYU5Wu2JINL';
const int kBobRegistrationId = 15755;
const String kBobPreKey102 =
    'CGYSIQVqqDXJXSKJhUHslutIlIQ42TL3hrHzBrczdpSJ0ZryVhogeMzc/nXdfc5uDc9S4dU92jIKfW31pv2QjP9u1jUw1V4=';
const String kBobSignedPreKey1 =
    'CAESIQXFcw4uHtomc9XIGZTdMiTXmkN1iCK/PGIScxcqLtxuFhogINzFIH0gHU/e60D/CpMtMnKQIrCSeh/BgRjilgZVFEsiQKyO'
    'efs4jS2eAbYLRcGQ7prwZ0WanjaEygmha8gy25t/IKDeytbWrrfVz/U8XFXNcd5ddE2QUdY2pmaYUDHeyggpMhJlwKEBAAA=';
const String kCarolFirstPreKeyMessage =
    'MwhmEiEFHJCf3LAIWmyIsU6+CMxhgHEPPoFkIYDGhUmXI8JVilcaIQUOmeD6NU4o8VM/aWPyV5yF8TXeIRwKEa1PItuyyNL3RSJS'
    'MwohBYN8qjYHdKgrGTeuhqnYAxx1IU7wHzp5TpwJKO7Ptlp8EAAYACIgLV7+qMRthKCJmyYc688UP4WWIcnRpM3k0eYhLtABGW8M'
    'LVLZ2BUQxyj3fjAB';
const String kCarolFirstPlaintext = 'carol first contact';
