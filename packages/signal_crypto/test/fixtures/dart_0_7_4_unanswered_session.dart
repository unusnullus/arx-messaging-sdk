// AM-1809 — records the Dart libsignal client 0.7.4 wrote, frozen as base64
// (the `CypherKey.key` blobs of a real database), from the synthetic state in
// packages/arx_signal_rust/test/fixtures/dart_0_7_4_state.json.
//
// Carol started a session with Bob on Dart and sent him one PreKey message that
// he has not answered: the stored session records no creation time, so Rust
// libsignal will not encrypt on it (SignalSessionInfo.canEncrypt) until Bob's
// reply acknowledges it.

const String kCarolIdentityKeyPair = 'CiEFDpng+jVOKPFTP2lj8lechfE13iEcChGtTyLbssjS90USIEBRlWQQOtil35lmnKnvOTXa4RuJi62SJCrx+kQu74t5';
const int kCarolRegistrationId = 16247;
const String kCarolSessionWithBob =
    'CvICCAMSIQUOmeD6NU4o8VM/aWPyV5yF8TXeIRwKEa1PItuyyNL3RRohBf+KjWizi+U20992CA5gfkVe+RxP+B20AhhUVbDWXhAG'
    'IiB5/HVtIwa10K9uACPU8Zol7l5CILQi2uJduBUjNK5vUzJrCiEFg3yqNgd0qCsZN66GqdgDHHUhTvAfOnlOnAko7s+2WnwSICAa'
    'jAaF9Uahv238FIGsdOf7Q0IywfI1Gwn5p7/mjUBlGiQIARIgYKYZVxcHwpZ+/PZRxAeDaEPucrNqJK0iPJMIeh0fWh06RwohBcVz'
    'Di4e2iZz1cgZlN0yJNeaQ3WIIr88YhJzFyou3G4WGiISIFNN9bHVjRrjBVi2N2Hhi2cp24xIeBlQpEA6iNp0Ab7CSicIZhIhBRyQ'
    'n9ywCFpsiLFOvgjMYYBxDz6BZCGAxoVJlyPCVYpXGAFQi3tY935qIQUckJ/csAhabIixTr4IzGGAcQ8+gWQhgMaFSZcjwlWKVw==';
const String kBobIdentityKeyPair = 'CiEF/4qNaLOL5TbT33YIDmB+RV75HE/4HbQCGFRVsNZeEAYSIAjvL+Tmme0ki4OuvBtoT6KLJ4WlKGFH0XYU5Wu2JINL';
const int kBobRegistrationId = 15755;
const String kBobPreKey102 = 'CGYSIQVqqDXJXSKJhUHslutIlIQ42TL3hrHzBrczdpSJ0ZryVhogeMzc/nXdfc5uDc9S4dU92jIKfW31pv2QjP9u1jUw1V4=';
const String kBobSignedPreKey1 =
    'CAESIQXFcw4uHtomc9XIGZTdMiTXmkN1iCK/PGIScxcqLtxuFhogINzFIH0gHU/e60D/CpMtMnKQIrCSeh/BgRjilgZVFEsiQKyO'
    'efs4jS2eAbYLRcGQ7prwZ0WanjaEygmha8gy25t/IKDeytbWrrfVz/U8XFXNcd5ddE2QUdY2pmaYUDHeyggpMhJlwKEBAAA=';
const String kCarolFirstPreKeyMessage =
    'MwhmEiEFHJCf3LAIWmyIsU6+CMxhgHEPPoFkIYDGhUmXI8JVilcaIQUOmeD6NU4o8VM/aWPyV5yF8TXeIRwKEa1PItuyyNL3RSJS'
    'MwohBYN8qjYHdKgrGTeuhqnYAxx1IU7wHzp5TpwJKO7Ptlp8EAAYACIgLV7+qMRthKCJmyYc688UP4WWIcnRpM3k0eYhLtABGW8M'
    'LVLZ2BUQxyj3fjAB';
const String kCarolFirstPlaintext = 'carol first contact';

// What Bob held after he read Carol's message and replied on libsignal v0.74.1
// (SDK 976dd88): his side of the classical session, the identity he pinned for
// Carol, and his reply. The engine since v0.110.0 cannot create this state.
const String kBobSessionWithCarolV0741 =
    'CssCCAMSIQX/io1os4vlNtPfdggOYH5FXvkcT/gdtAIYVFWw1l4QBhohBQ6Z4Po1TijxUz9pY/JXnIXxNd4hHAoRrU8i27LI0vdF'
    'IiB0qyz6YK38fgRRY5j4vJbbuI7kCIMEFelW7Kf0/eoqozJrCiEFDMvm6P8dGtMoWKqeQkazInNEmzts73Nd3fqu+Z3rRl4SIOhf'
    '47XUDAHO2AvFLVXB7mmhl9xu15viPVN431wFurxuGiQIARIg2vWxiFyu2R3HzXHFA2rWYFNJdUSHnQUJeF05kcPZI7E6SQohBYN8'
    'qjYHdKgrGTeuhqnYAxx1IU7wHzp5TpwJKO7Ptlp8GiQIARIgYKYZVxcHwpZ+/PZRxAeDaEPucrNqJK0iPJMIeh0fWh1Q935Yi3tq'
    'IQUckJ/csAhabIixTr4IzGGAcQ8+gWQhgMaFSZcjwlWKVw==';
const String kCarolIdentityAsPinnedByBob = 'BQ6Z4Po1TijxUz9pY/JXnIXxNd4hHAoRrU8i27LI0vdF';
const String kBobReplyToCarolV0741 =
    'NAohBQzL5uj/HRrTKFiqnkJGsyJzRJs7bO9zXd36rvmd60ZeEAAYACIgWDj/mXBBG/VADi5yBkR/C3mcyZ09vclX8iI8bs5NAk4u'
    '/fpf+0k4zg==';
const String kBobReplyPlaintext = 'reply on the old session';
