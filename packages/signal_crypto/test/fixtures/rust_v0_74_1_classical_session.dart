// AM-5076 — a classical (X3DH) session libsignal v0.74.1 started (SDK 976dd88),
// frozen as base64 from synthetic keys. Dave wrote two PreKey messages; Bob read
// the first. The third message is from a later classical session of Dave's that
// Bob has never seen. The engine since v0.110.0 cannot create any of this.

const String kBobIdentityForDave = 'CiEFfGFc/hUQxNyhJ6LaNgI3NtGX1QaMwfnJif1AnzwgJEASINiHPFeqmUoGZ0mvgv3pKAQ0pA1EZNjH4g2ooDfp8aBj';
const String kBobSessionWithDaveV0741 =
    'CvQECAMSIQV8YVz+FRDE3KEnoto2Ajc20ZfVBozB+cmJ/UCfPCAkQBohBUptDp8Wqcf4JSSs00P4jVYhCCLn/nFPiBHicvlJcc0z'
    'IiDfC3xVZOaMgStrR/fqpiKkf2ErGHt37vrpK5AgKvBcZTJpCiEFSv4gMBSqtI8drRWLh3T/eb/+H075pdA5aFaeh2+VVkgSIOAk'
    'gIyRsQ3L6qUIyrXwezvjH64RSN+G35Q3IYVMw+tTGiISIA/ZW0giUseSN3sFdYS6nWS+I2qvR3kIZ39i0DS36LZNOkkKIQViZo+w'
    '+MQn7GIC/tVZCAAfZNbuzdV8yRKnYhOmO4tLLxokCAESICLw5dOpSWa+E6NZrd6dpTWw5UMfbVrJzMFFTYdHgow/UNcIWK4RaiEF'
    '0Ya4pWNPkthZ2wC7kgDh5QjvmHUod41utnaqpkHcDR16qAIScAgBGkgKIhIg54hCne+AF39UT9DSYEMFUMGLEotWl+uyC7sL+dJ3'
    'Z9wSIhIgf41YISDgloxV2Hgj00inBNhe0Ik/gHWNtxJHqT3aLcAiINwsT1uosIt42noRc+Hxh82CjE5LUV7CM4jM8lO5/Hp1MgAa'
    'swEysAEKSAgBEkQKIKnJwjpbc+jrEsdQR+/IkBrgxmkYoipDTn9ZfWCbKJBFEiCS4wGeF1vrz13KE2mDQPkc9Ziilhq6O+c+qouD'
    'ghFu3hJkCDAQEBoEAAC81xoEAACukBoEAABdExoEAAAOyhoEAADXdRoEAABu4BoEAACwwhoEAAAzPBoEAAD/mxoEAACSlxoEAAAv'
    'EBoEAAAQgxoEAAAahxoEAADjgRoEAAARVhoEAABQcQ==';
const String kDaveIdentityAsPinnedByBob = 'BUptDp8Wqcf4JSSs00P4jVYhCCLn/nFPiBHicvlJcc0z';
const String kBobSignedPreKeyForDave =
    'CAESIQWRJSRLLYa9YChigL42Xy6SOpIdbFEj7wyt9aGBtx11BRog2HC7M3lTL8CNeaItJHWOl1eM3rHbmaxXF5wFBP7EZ2IiQIaf'
    'v5SnS3dWEGBbSnpsu1Acwxn8cqlD0JjRPGhxR9z/S/wIvfPI510jCX8oukryT4z1rF6ovrFbcE/EzTpSWwIpoe5aoqIBAAA=';
const String kBobPreKey201 = 'CMkBEiEF8KGLKpvxq7a96ELp999LHT/vm0asc+sdtZOybuvXh24aICgyzW+1yIM80HDi8/uufA7vVcpqueQpug0dAFQBLmJ6';
const String kDaveSecondPreKeyMessage =
    'NAjIARIhBdGGuKVjT5LYWdsAu5IA4eUI75h1KHeNbrZ2qqZB3A0dGiEFSm0Onxapx/glJKzTQ/iNViEIIuf+cU+IEeJy+UlxzTMi'
    'aTQKIQViZo+w+MQn7GIC/tVZCAAfZNbuzdV8yRKnYhOmO4tLLxABGAAiENAJi0s4i59DgGa6t9LBBQkqJQEBAAEBCse5WiYrLAAE'
    'XF6OEzdDKpTfzzDT7l6d5GUW8FUWpQubOj3Iw0JK3CjXCDAB';
const String kDaveNewClassicalPreKeyMessage =
    'NAjJARIhBeyKPiTQh+l9mwkH0uW+ckg3n+1jldt1kWgQL1iGOYRnGiEFSm0Onxapx/glJKzTQ/iNViEIIuf+cU+IEeJy+UlxzTMi'
    'aTQKIQXj4yCBbt2qKP/plpkOTGIUpUOF8zzjf0FXmTIE2zvELxAAGAAiEJ9Cx5b/ceCu1nJ/tyfFbKMqJQEBAAEAvtmBbbvUETno'
    '94f9B8LSEJQjRSA4XMIWnVm0xucxLYJ34mm/3yQfRijXCDAB';
const String kDaveSecondPlaintext = 'dave two';
