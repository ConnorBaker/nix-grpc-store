# The `integration` branch

Our integration branch is what the farm builds and runs. It is not meant to go upstream as a whole. Its history has two parts. Up to `b892622e` it is upstream `main` (Mic92/nix-grpc-store) with this fork's topic branches merged into it, one `git merge --no-ff` per branch ("History up to the landing merge" below). On `b892622e` sits one merge, the landing merge, whose tree is its second parent's: a line built from upstream `main`, every open draft pull request of ours on Mic92/nix-grpc-store, and follow-ups. Each draft is its own unit and goes upstream (or not) on its own.

## The landing merge

Landing merge first parent: `b892622eb26bfcfb639096ded1b70c104b8a46b1`

Landing merge upstream `main`: `9b62e79c3b40f3a0d2679d48e69ac66e00826bb1`

The second parent's first-parent line starts at upstream `main` `576c2ad0` and has 228 merges, one per head taken, stacked drafts after their bases; upstream `main` `9b62e79c` is one of them. Where inputs overlap, the merge resolves toward the behaviour our integration branch had, and its message names the files. The line's other commits adapt the inputs to each other (includes, test helpers, clang-tidy, tests moved onto the line's waits), restore this file and the script from `b892622e`, and carry commits of our integration branch that are in no draft: `daemon: load the OIDC config outside main` and two of the pins below. #448 documents upstream's behaviour (a builder stops a build once its last caller is gone), which our integration branch changes on purpose: its paragraph in docs/farm.md is superseded by #451's, and an empty commit on the line marks that. #449 and #414 are open upstream but not ours, and not inputs.

"Drafts" lists every open draft of ours at the landing, with its branch and head. Many have closed since: most of their changes are offered in the bundles #550, #556 to #569 and #574, some in another form than the one merged here. "Other heads" lists the heads merged on the line that no draft holds: follow-ups in no draft yet, and earlier heads of drafts and follow-ups that a later head replaced, kept as ancestors.

Pins, at the landing: niks3 from the fork at its lost-NAR fix, as row 43 (upstream's again since, see Reverts); nixpkgs at our integration branch's revision, not upstream `main`'s bump; the plugin built against the farm's Nix with Nix pull request 16433, as row 4; Tribuchet at `cef31c92` (was `05a14690`, a commit on no branch), which the lease test needs, so flake.lock then differed from `b892622e` only by Tribuchet and its inputs (niks3 has moved since, and `nixpkgs-stable` was added); the handover-chain check's old daemon at #462's head `4a1f866c` (was ConnorBaker's `d279c64c`).

Behaviour that differs from `b892622e` on purpose (the tree diff is 152 files, this file and maintainers/integration-status.sh included):

- Upstream `main`'s changes that our integration branch predates, such as per-system tunnel routing.
- A placement nobody claims is asked about at the node's store only after the expect timeout (60 s), each batch on a connection of its own, and given back at twice that (#529, #530); `b892622e` asked after 10 s from a thread of its own.
- A non-root nix-daemon is not held to 0 slots by the build-users group (#431).
- A NAR fetch cut off inside a path asks for that path again from its start and compares what comes with the bytes it has (#574); `b892622e` asked for the rest at an offset.
- The daemon sends `x-nix-accepted` only to a client that asks for it (#415).
- A bounce is refunded only if the worker had the build; `b892622e`'s refund could loop while another client kept the placement.
- The client forgets a cached absence once the daemon reports the path valid (#518).
- Fatal errors and logfmt values carry no colour codes (#503); max-jobs 0 counts as 1 (#491).
- A build answers with the outputs it was asked for, not with every output of the derivation (#563).
- An idle exit stops accepting first; a connection that arrives then waits for the next activation (#511, #512).
- No log flush before a reload's fork and no `stopLogWriter`: the stderr writer starts after both.
- Some takeover failures (accept4, an offer off Linux, a signal in the offer's wait) differ in a log line or an earlier wake, not in outcome.
- The farm VM tests stay one farm check as upstream has them (plus farm-restarts); the vm and vm-upload checks run the daemon without systemd's watchdog (tests/nixos-test.nix:101), while the other VMs keep the unit's 30 s (nixos/daemon-unit.nix:53) and handover.rs checks its pings; the lease test's worker has 3 GiB; the push test keeps an alarm on Linux.
- Load's repeated machine field is `machines` of `Machine` (src/daemon/machines.hh), wire-compatible with `farm` of `FarmMachine`. The option `farmFile` is `machinesFile`, the flag `--farm-file` is `--machines-file`; neither has an alias.
- Session roots are on disk: a unit not made by our modules needs a state directory its user can write, best by `StateDirectory=nix-grpc-daemon`, or clients' builds there fail.
- `minFree` is `10G` by default in the NixOS module: a host with less free under /nix takes no new builds; `"0"` turns it off.

Four tests on the line take our integration branch's form: #497's test of a user that misses a rebuilt input again expects the job placed again with the input unnamed; #431's VM subtest "no more slots than nix-daemon has build users" runs where our integration branch applies that bound (transient builder units, after startup); #469's lifecycle test is our integration branch's (an input collected after the plan is built again), with every wait bounded; and the farm test of a repeat answered from the cache collects its output through the same helper as that test, our integration branch's collect(), now in tests/e2e/harness.rs. #413's farm test of a max-jobs read again on SIGHUP waits for worker1's outage and for the counted slots, every wait bounded, and every journal wait (wait_journal_above in tests/e2e/harness.rs) ends after STEP_SECS.

The "Open" and "Not tested" items under the history were written at `b892622e`. Read again on the line, all four still hold: src/client/build.cc:171 and :420; src/client/bounce.hh:22; src/daemon/cache.hh:161-172 with src/daemon/main.cc:948; src/daemon/main.cc:935 before :948. Whether a test now covers the last one was not checked again.

Coverage: the landing merge is gated before it is pushed (lint, package, and every x86_64-linux check, all VM checks included), with the results in the close records. This file claims no result.

## Drafts

| Pull request | Branch | Head sha |
| --- | --- | --- |
| #260 | `daemon-floating-ca` | `5113e970046a7bca913c0b9c2082f6624e2d3875` |
| #390 | `vm-test-units-notify` | `7adc877cd7559d04bceaa1e73cd3d4aab071b6d8` |
| #391 | `wait-port-listening` | `cdedb7c74f1e34c1cb3298f6f45db0c6b8536a65` |
| #392 | `derivation-options-header` | `a7c82023e4ff3ca95f305cf550732946bbf63bb8` |
| #393 | `build-log-whole-test` | `61acd6908222559d6154e134a76b03db77fb0c92` |
| #394 | `call-test-interrupt-comment` | `27fecec3c4708ca14205e9bc7f28ac0a2bd0ea56` |
| #395 | `builder-greet-with-drain` | `974b6aaa80711876c96fa1eca7a3f4d8856a0a60` |
| #396 | `build-log-drop-outside-lock` | `808277b1b730fc6632403ebb600bfbb3d0fe42d9` |
| #397 | `push-log-test-room` | `13531d4f9ac7ba7b45512523985f9ca5ffb8e965` |
| #398 | `k3s-drain-counts-own-bounces` | `e4a4240dbc28dbdbaad9b46179a40167f12a0fd8` |
| #399 | `scheduler-test-givers-take-turns` | `3cc2349d372f87d7642893c3f4941a5927f3094e` |
| #400 | `check-image-daemon` | `57d4fd97c3828094e88a89148b7c07e5a5fa202e` |
| #401 | `client-output-map-on-first-use` | `e53b3ae42ed31ec29d37df86e3d415c35f45504a` |
| #402 | `drop-unneeded-code` | `bd046ce4c20807e00fa1d2dead22d5625535ff6a` |
| #403 | `drop-drv-ref-test` | `df7edad06dfe1e0f66a9ebb24c070a21a5446c1f` |
| #404 | `tunnel-test-no-sleep` | `2a5e3b8a1e0b2f9a65d74c0334bc8d16e85eff50` |
| #405 | `worker-latest-placement-id` | `0e6ac05094357f874423cb5fcf1f85e7a3b5219f` |
| #406 | `client-retry-shutdown-cancelled` | `9a8a1b8a5ed5af9508c767d34d894f93565c7413` |
| #407 | `client-drop-query-missing-fallback` | `bf5d0b93393deaee202dd2725d22c648d9810b10` |
| #408 | `dispatcher-replaced-session-tests` | `a8a902469ffedf2875c1aca0aa112c5d892c4e16` |
| #409 | `attached-caller-other-limits` | `2aa654c887a7dbc3584e86934ff838cacfaead35` |
| #410 | `daemon-survives-sighup` | `5ec842add1b8c600748690bebf8b1414b63b6d81` |
| #411 | `drain-lets-uploads-land` | `69f54de67c3492506d4d10d2aeb3864eb1c86931` |
| #412 | `nix-2-34-floor` | `c5548c9d337834fe83aec483d96dc1033ccb43d8` |
| #413 | `daemon-max-jobs-on-sighup` | `af7a83b95fd876f5f32cb8fc75a85e4177691adf` |
| #415 | `upload-counts-from-accept` | `1c4d3010eb89dcadc1333c04d4dfc193dbb3eb27` |
| #416 | `hook-job-lost-input-producer` | `18ffd3779e86c809956099771f8d04aeb2c684cd` |
| #419 | `session-holds-planned-inputs` | `00d34d900f64a97d695b6604150ea920662ba155` |
| #420 | `bench-latency-min-free` | `0ca4409569ddf4b8ac09aadce8a7c0f3ba35e730` |
| #421 | `spec-negated-runs-fail-the-check` | `1c39993e8e437cdb3f0dd6862db7828a942ed107` |
| #422 | `farm-drain-attach-test` | `7c82e1d797f15139deac9e0cae875fb2803a868b` |
| #423 | `bench-latency-counted-steps` | `f82fd13f1a86e82731dd82825f9ff612cae98142` |
| #424 | `nar-fetch-budget-renews` | `4f190057ed3cea7a321a14e0bca914f0a49c871a` |
| #425 | `scheduler-pass-over-publish-failing` | `46e646891f6ca0a721e5cb6fed203aa0dc078e2f` |
| #426 | `builder-claim-flag-test` | `24e7cb16d3ec099b60e00f5f76f0148dfa3c35e1` |
| #427 | `client-load-grpc-on-open` | `2178a0e95daa7419fc233b7e222a3a12930aaadb` |
| #428 | `topo-sort-skip-absent` | `6c980b1bb161d166b2c12658e5dcd7a94341ce4f` |
| #429 | `query-valid-again-once-held` | `0a665648a8e4f5c76f31330c3197fc676cf5d8ae` |
| #430 | `daemon-bound-ports` | `5286087d8972224be0e7a22ed61cb1c37c9df497` |
| #431 | `scheduler-max-jobs-as-stated` | `65ae358c4c5be2ae2ee2a3dd0c91f50aa5306841` |
| #432 | `takeover-handshake` | `d1732a9aea2350c7e50f926ba54f93f6e91d2907` |
| #433 | `single-node-reload-takes-over` | `979f09fee295a2027623d19c15b04c5242308c68` |
| #434 | `takeover-stops-tunnels` | `c3a751d87e910b99c62ab72095f8ae756de15776` |
| #435 | `client-output-map-not-trusted` | `9926aa75da89f876b2958a07ce4a83bd58aeebc8` |
| #436 | `store-hh-unused-includes` | `90f2a02ce13df8049bf872271d35a9468cab5519` |
| #437 | `lifecycle-test-wait-active` | `de6c505b20044cb2a2fd173f5e0216e405b778b5` |
| #438 | `builder-full-disk-gives-back` | `59e13c3e70a0e23010d49890f134bdff0ae1afc5` |
| #439 | `drain-expires-sessions` | `fd8f3b98c60132b8c8fb9970e4c0121fe16ebb89` |
| #440 | `nar-fetch-resumes-at-offset` | `6857452e6f532a643791d46473bd391db320a014` |
| #441 | `keep-queued-build-after-clients-left` | `a9fa2b268ab33a5216338ba1ade7b2b2cf6461e3` |
| #442 | `client-cancels-bounced-job-in-order` | `d96a81992a445e1f547c6ce54a9ef20964e9510b` |
| #443 | `placed-build-ends-earlier-running-on` | `eb4785e81538ce123b28ac5decd45c0338ec927c` |
| #444 | `daemon-log-writer-thread` | `b56dfcb67b66e51255d1362c507438610d7cdfde` |
| #445 | `client-grpc-linger-setting` | `5c4a7e4c66d0504464e00fff0e3fbe700c3c1f00` |
| #446 | `push-child-own-stderr` | `87d731f8170abfd3e3aac55aead4249db83417b3` |
| #447 | `builder-machines-file` | `21e4c277aab4943a3d7146db364e723a83f34c2c` |
| #448 | `docs-build-ends-with-last-caller` | `7271fd8cd63d00994cad1328d380e0286ceda2c1` |
| #450 | `farm-restarts-check` | `c39370c75460e5605e77538f30d138bed0e32343` |
| #451 | `builder-keeps-build-across-cut-stream` | `67c6a19b01888ab7c0d6187b7bc94405a6a52d56` |
| #452 | `retry-zero-narinfo-ttl` | `1e3c2ccf185d7b609eb108b2003de74ff1cb939f` |
| #453 | `floating-ca-tests` | `3abd59bd268fd4693001a9e23986cf7c6f3abc02` |
| #454 | `stale-trace-reading` | `9b253be8291ddc283a230be5dfa1f9814a25d4eb` |
| #455 | `dispatcher-session-left-tests` | `fbd9bfa8b8831abb8d2f9c56bfebadf06e268566` |
| #456 | `startup-wait-idle` | `76cf300748676e508645c8715b3620fc366d6609` |
| #457 | `keepalive-cases` | `a5c694c6e4e43abf8ee493799f04b2f54e373d1c` |
| #458 | `lease-ids-and-release` | `793b59a3512c6b2ddaee1b75f335fad9f8ceaed5` |
| #459 | `retry-test-stopping-server` | `3a2f71fc893f060784056d3b492290e60ec5afa4` |
| #460 | `load-max-jobs-membership-test` | `a84f7a23b46b924991a6756ea4b968296ac17be6` |
| #461 | `farm-killed-builder-cutoff-tests` | `c003aab120a0e2ad97123fd058f00a411d125598` |
| #462 | `offer-refuses-other-unit` | `4a1f866c92cd3181544d449ccfa30ee7f959e8eb` |
| #463 | `successor-sockets-bound` | `f18cd55d139761ec0e557a5a7d483803109f8b82` |
| #464 | `linger-cap-max-linger` | `36efa96bc82926044283b82bb6066a40b9846a97` |
| #465 | `build-client-script` | `da73c383c51a0250a007eeebcbf278b0a77cda0f` |
| #466 | `takeover-older-links` | `0cdaffb2bab8d9eb1c1906ed9e48a81462338652` |
| #467 | `session-ttl-flag` | `5a89b043124b373b8a8395206012665d4bccbc12` |
| #468 | `build-users-none-no-slots` | `4ca67d545ec72ee1a66e922a05088b23ecfa68d9` |
| #469 | `builder-names-only-lost-inputs` | `f431e7e0d33a603516b8bad25d75db58e18d5ac0` |
| #470 | `takeover-follow-ups` | `ec559e055be17dfd533fade0076810a7f1e0c78e` |
| #471 | `hook-job-producer-first-miss` | `306731d2618a1d7aa73cb6128d142f9273e0f6a1` |
| #472 | `load-max-jobs-field-3` | `b41a6525a403acffe53e394e7d4b971a5287578e` |
| #473 | `load-publish-failing-field-2` | `33673c91d97c1f87190e9afd2d9ad7d357f8d303` |
| #474 | `machines-repeated-fields` | `013e727f8ea242f084cd9e4883e5f9278af47c0b` |
| #475 | `takeover-guards` | `a756336830bb4c471adecc07068dabb4f46d3b00` |
| #476 | `first-bounce-of-leaving-worker` | `33eea08aab2f38e6b1edae83797a7e2804aaddf8` |
| #477 | `leaving-worker-upload-hand-back` | `1545cd98f555dd5a4792f236070ce6daf3edc8e7` |
| #478 | `quiet-client-expect-give-back` | `08a49f8b0e5bf093f4f5b02e73fe8cb9f9245976` |
| #479 | `own-credentials-fail-at-once` | `4d1f0a837e9cdafa382771923a476f78b69d3ec0` |
| #480 | `follow-cut-build-call` | `078d37ecbf27455c46434953b08bfd5773b77354` |
| #481 | `keep-broken-call-builds` | `0a59db0cde6b052c06b32d7eda73f6f50515520a` |
| #482 | `takeover-orphan-hold-revoke` | `746b3fab8d899f3004fe16db40285ef9862e7e9a` |
| #483 | `log-writer-fork-safety` | `5b9c20affa40f60f0c6a2959857fbc68518bc5e8` |
| #484 | `log-time-without-gmtime` | `155e3f654c7feccd53ae0e73678a2c7d66c560f1` |
| #485 | `push-child-stderr-ack-reader` | `9401009f0c3885add285047326f6418a000fb49e` |
| #486 | `log-writer-write2` | `76d4ebcfb822d075e4096cf059f9cc65c1681ec5` |
| #487 | `retry-test-fetcher-shutdown` | `5152b5252be92c65354bb34774d753a93f6db08d` |
| #488 | `docs-session-ttl-min` | `280b08c5bfd85b351e3ee3149ff1b7bf82fe680b` |
| #489 | `docs-lost-input-republish` | `3c57052d59eaff27b02aecd3bfe6827756456ebd` |
| #490 | `docs-narinfo-refetch` | `4fd42c85881322e580c26f98dcceacbc479c85e1` |
| #491 | `daemon-max-jobs-zero-one-slot` | `07e3bd119e44dc2bc617ab11ff7c027936e536c9` |
| #492 | `scheduler-publish-failing-worker-key` | `ceda1012d3689ea59554d530b73fe15affb7f1a9` |
| #493 | `docs-lease-keeps-state` | `6bbaa2faeb8ba451ed071ca21d8251202a6f9af1` |
| #494 | `tests-lazy-plugin-client` | `bf0ae387ec40bd0e825d03c86f14bbb38d1ffff9` |
| #495 | `lazy-plugin-grpc-linger` | `e62fbb15b362da0829e34e20713564704026f86a` |
| #496 | `tests-machines-file-unreachable` | `60deff2efdd13ddeb8d1e7f09e20eac8bfc1e4cc` |
| #497 | `client-give-back-missed-recovered-input` | `2f1e0fabd9ec6c3c60218b9ca1fae6748c48704f` |
| #498 | `client-refuse-fresh-nar-offset` | `95645757e2d67fb240f6df28f455f4e3ec913be8` |
| #499 | `client-interrupt-cancels-nothing` | `cb85e67160010237c7164e9ada30683136aeac0a` |
| #500 | `client-cancel-refused-read-unreached` | `927c5847f592b49139a73b2df4edefc2b4b13fc3` |
| #501 | `tests-lease-revokes-reach-workers` | `52c17536ce65cec8f9b90b89fe57bd3e2fcb25c3` |
| #502 | `logfmt-tests-for-thread-order-the-exit` | `845f54d233fc5e9877f3935ccce0adfabcef52ea` |
| #503 | `daemon-keep-nix-s-colour-codes-out` | `278d9e6654c722e68227039f7f863c7bac943eec` |
| #504 | `revoke-a-kept-build-once-uncalled-while` | `a233e215a257c2f7d3ce5cf2af2263d433a3a019` |
| #505 | `tests-the-takeover-across-a-rollback-an` | `9fdaae2e0e16c45507ff3c8147b074fdff72801a` |
| #506 | `takeover-a-reload-from-a-process-that` | `4bf076c48c339264c5964603c84e743bb022a975` |
| #507 | `takeover-the-daemon-checks-that-the-manager` | `67f3cb33ea0025de8ec9906019d4de4bbec3c3f6` |
| #508 | `tests-a-build-followed-across-a-takeover` | `67d15bca8e1e7f731f39b46239c1aa6278dc6250` |
| #509 | `tests-a-stop-after-a-takeover-drains` | `8158334c2820aecbdd05c7d99ca07a7b3939ed4a` |
| #510 | `daemon-give-a-fetch-back-when-the` | `49309d174bd781dd65a9256c1e0f69b9d6d559bf` |
| #511 | `daemon-stop-accepting-before-an-idle-exit` | `3f79c42d8ac47438c104a4c7dd2d969cca7860ec` |
| #512 | `daemon-stop-accepting-before-an-idle-exit-acceptor` | `8c84c6e7f2e65e3e486cba026036c81a630734f7` |
| #513 | `daemon-a-quota-exceeded-is-a-full` | `d1f754dfc29e0c39e23a00542013219ddc65c81c` |
| #514 | `daemon-a-store-with-no-inode-or` | `56a320c500702587902723370ac7e8b44a53d275` |
| #515 | `daemon-a-full-builder-answers-a-path` | `866c807839ff2df6d735762805cddab0a44b1451` |
| #516 | `scheduler-log-a-held-build-revoked-at` | `7fd41918fb542b02a20379d6fe24f67cfe69555c` |
| #517 | `daemon-name-a-build-s-client-session` | `ae601caa25bcff8906bf62793023600517dd9480` |
| #518 | `client-sort-the-paths-the-daemon-lacks` | `d66ec4bd6734377fe1ce0bf96cf6862c49337910` |
| #519 | `client-name-a-floating-derivation-s-outputs` | `1846dc17e56a5209328c7f11e631ff972c895c49` |
| #520 | `client-ask-querymissing-s-validity-in-batches` | `2564ec334ddb897096fdfc2d151bac1746c217a1` |
| #521 | `tests-wait-on-events-not-deadlines-bound` | `bbd2be3e44a4086ce02dd17a114e3ddd7d77c79f` |
| #522 | `client-ask-every-queryvalidpaths-for-this-client` | `80615b5a809b74d1d2070a8b458ef2960defc0c0` |
| #523 | `tests-wait-for-a-vm-s-port` | `594e6a301758eafba8a7e7bb55c1b33b2e6ef6fd` |
| #524 | `tests-lease-chains-through-a-tribuchet-hub` | `98024c1f589ce645af79c7f6b40db2594fc26471` |
| #525 | `scheduler-client-read-and-send-the-refused` | `b7fd89e81d697a413631ebb777f9b77c0ba99b91` |
| #526 | `takeover-a-reload-exits-with-the-verdict` | `897af943974919ab11d901345b7997e792fa18e6` |
| #527 | `tests-a-bounced-job-s-placements-do` | `8d8352c96baa33759a3d36a0a238a048b03dda3a` |
| #528 | `tests-find-a-build-log-waiting-on` | `2543fb2b9984431d4c01ca34921e4c07ce715acd` |
| #529 | `builder-settle-a-placement-nobody-claims-from` | `228af94636a42c40ffec9feab19a10beb5044d7b` |
| #530 | `tests-a-placement-nobody-claims-is-settled` | `f4d69e5744a459fbc0c041b53b23fa65c2595dd7` |
| #531 | `builder-count-an-attached-call-from-its` | `254f5ed5021679f86e6a0d6ede55c27149d90357` |

## Other heads

| Head sha | Subject |
| --- | --- |
| `028703a599d6e9b690e18ded4131352ba6b50383` | tests: the client binds the plugin's grpc-linger |
| `04e7640e728e1980dd237c3498e1528df5ab7e36` | takeover: the daemon checks that the manager adopted it before it serves |
| `0acae39e368fe5eaef0615fcd1f5c50863c125c5` | daemon: print a fatal error without nix's colour codes |
| `188c3f58b2cb318fa1d24c0bbcf3f56870a6aa98` | tests: a placement nobody claims is settled from the node's store |
| `1e22beb10a1fb8db2c8bfe2b4ab4d5878eb03158` | daemon: stop accepting before an idle exit, with the takeover's acceptor |
| `1ef8bbbf3939421f5ec3938cce04446ac918b2e8` | daemon: stop accepting before an idle exit |
| `2da87469eaefb6744c57c295e0f4bd760429c6e1` | tests: a stop after a takeover drains both generations' builds |
| `336d4c39750b320476361811871392d967732e4f` | daemon: stop accepting before an idle exit |
| `35af75b7a0b2f8fc6fd6ef930de7294a2a180fe7` | builder: settle a placement nobody claims from the node's own store |
| `37395bcfc83a7e137169e498eaa4999325fc2154` | tests: a build followed across a takeover outlives the old linger |
| `3afe8eac794bbad2766f4cd208534122671f34dd` | client: a worker out of space answers, it does not cut an upload |
| `3b875825d9b94ccc7d9cd4f0dbc0955e59f5bcbf` | tests: the stats series waits end by a deadline |
| `51ecd0619e2a71aeeb34e8b53130f0b4f52f9011` | takeover: the daemon checks that the manager adopted it before it serves |
| `5a7f7ff03ffdd219de8e261cb6d9bd6a466887db` | lease-test: the chain's held builds fit the worker, and their waits end |
| `664e31bd4767854d690b5891604b9b16b0382c58` | takeover: the daemon checks that the manager adopted it before it serves |
| `70397998d94d3000357a8ab0c3ecaa44ac0dcd87` | client: a worker's full disk is an answer, not a cut |
| `7a7455b8a0df208ce9ff6d7f69c996d17dfad6eb` | tests: a build followed across a takeover outlives the old linger |
| `7e69c8c89f9de5a954476cd90d58126a04674f8b` | tests: lease chains through a Tribuchet hub and worker |
| `8864df91550dd83ad01b67fe2fe02b5338f0407f` | tests, docs: a full worker still names an input the cache lost |
| `889a68da69b7b3972d4dcbbb1da334714060f79e` | daemon: stop accepting before an idle exit |
| `8a9c27ab297bd5699018edab25a6e198bfc92d63` | tests: a call is answered while the daemon's stderr is full |
| `90ee5d186530987eb16a843b2f10288fb9c9f095` | daemon: stop accepting before an idle exit, with the takeover's acceptor |
| `921b6c329f5420c765c9e0b639e23ebed1b1b672` | tests: a reconnect keeps its build, a late Done its new placement |
| `a0350f6b263edf75f94caaf050a1b135133ac978` | takeover: the daemon checks that the manager adopted it before it serves |
| `a4e54dc4a61b06180bc7ebf95337c0e4d4048475` | daemon: stop accepting before an idle exit, with the takeover's acceptor |
| `a7330cff2eaf62999611e735b058fc65cd2dee41` | tests, docs: a full worker still names an input the cache lost |
| `ac9bdbacc1bd07e6a57de2d1db4c407d173bf43a` | docs: a lease keeps a build in whatever state it is |
| `c950154f57ddf20e9af2b6b109e7a179bbd58883` | proto: a lingering build stays assigned and running |
| `cfdbada497a093a9cb21fb0164fc002504f1fc3c` | tests: a machines file that cannot be reached is unreadable |
| `da04077e5253385313180381600467b81ba78af1` | tests: the takeover across a rollback, an idle exit and a crash |
| `ef07904fdb6e18013451330fef54e96bff44b393` | client: a server that accepted a call was reached |
| `f1228467e9857e72964bf0bd6bb34a787c671351` | tests: bench-latency asserts round-trip steps, not wall time |
| `f194e3af4b3426d6cefd6ef97b60bb5e5d35d233` | client: a worker's full disk is an answer, not a cut |

## History up to the landing merge

Up to `b892622e`, this branch is upstream `main` with this fork's topic branches merged into it, one `git merge --no-ff` per branch, in the order below. Each topic branch is its own unit. A row whose branch is now a draft above has a later head there; the row keeps the head it merged.

Each topic branch is a linear stack of commits on upstream `main`, or on the topic it depends on ("Stacked on"). A topic that depends on two or more topics sits on a merge of them; the reason is in the table. When two independent topics touch the same lines, the integration merge of the later one resolves it, and that merge commit's message names the files.

`integ/<name>`: the integration copy of a change that also exists as an upstream pull request or upstream commit in another form (rebased, reworded, or merged upstream after this base). The pull request branch keeps its own name and is not changed by this branch.

Coverage: each topic branch below was built alone, x86_64-linux only, as `packages.x86_64-linux.default` (which runs the unit tests), and passed. That is all that was run per topic. The full check set (all systems, VM tests, clang-tidy) gates this integration branch, not each topic alone; run it on a topic before that topic goes upstream.

- `scheduler-uncap-max-jobs` was also built alone as `checks.x86_64-linux.clang-tidy`, and passed.
- Topics 47 onward were built alone the same way, as `packages.x86_64-linux.default`, and passed. That build does not exercise `lost-input-rebuild-hold-test` (its tests are in the farm e2e crate, which compiled alone at the topic; the tests ran in the farm VM checks of the integration gate) or `vm-test-running-time-bound` (VM test `.nix` files; built alone as its own `checks.x86_64-linux.waits-bound`, and passed).
- clang-tidy (`checks.x86_64-linux.clang-tidy`) has not been run on each topic alone. A review found it fails alone at `single-node-takeover` (a missing include in takeover.cc, added by a later topic), `integ/daemon-floating-ca`, `takeover-placements` and `greeter-stop-before-finalize` (includes in options.cc). It passes on this integration branch.
- `tunnel-takeover-test`: its own VM test (`checks.x86_64-linux.tunnel-takeover`) fails at its head, as it did at the same commit in the old linear history; later commits in `integ/tests-event-waits` fix it.
- `farm-name-lost-inputs` and `farm-hold-planned-inputs` sit on this branch itself (`addfe736`), not on upstream `main` or another topic. The full check set ran on both on x86_64-linux and aarch64-linux, the second at its previous head `b36f8598`. Its head `d4950b61` adds only unit tests. The full check set (35 checks on x86_64-linux, 31 on aarch64-linux, and `packages.default` on both) ran again on this branch with both topics merged.
- `client-unfollow-bounced` sits on this branch at `addfe736` and merges after the second merge of `build-client-session-name` without conflict. The full check set (36 checks on x86_64-linux, 32 on aarch64-linux, and `packages.default` and `packages.bench-latency` on both) ran on this branch with it merged. Its `bounce` check also passed at the topic alone on both systems.
- `daemon-stderr-own-threads` sits on this branch at `addfe736` and merges after `takeover-test-wait-grandchild` without a textual conflict. Its merge resolves a semantic one: log lines now reach stderr from a writer thread, so session-roots-test (from `farm-hold-planned-inputs`) flushes the log around its stderr capture; without that its eviction checks fail. The full check set ran at the topic alone on x86_64-linux and aarch64-linux (34 checks on x86_64-linux, 30 on aarch64-linux, and the 25 packages of each), and again on this branch with it merged (36 checks on x86_64-linux, 32 on aarch64-linux, and the 25 packages of each). Its thread-limit case (`push-limit` in `packages.default`'s unit tests) needs a user namespace; it ran, and was not skipped, on both systems at the topic.
- `client-bounce-residuals` sits on this branch at `4ffd5d0c` and merges after `daemon-stderr-own-threads` without conflict. The full check set (36 checks on x86_64-linux, 32 on aarch64-linux, and `packages.default` on both) ran at the topic, and again on this branch with it merged.
- `log-time-without-tz-lock` sits on this branch at `18fdbe55` and merges without conflict; the merge's tree is the topic's. The full check set (36 checks on x86_64-linux, 32 on aarch64-linux, and the 25 packages of each) ran at the topic.
- Open: `notTaken` (bounce.hh) still reads "connection failure" or "connection timeout" in an UNAVAILABLE as a call the worker never got, also in a marked answer that quotes those words.
- When #550 comes in with `main`: its `validHeld()` holds the paths before the only validity query, also those a worker lacks. Here a hold is a root on disk, and a plain `nix copy` names a session too, so what it uploads could not be deleted for an hour (seen in `vm` and `farm`). Keep this branch's form: ask, hold what is there, ask again.
- Not taken, as not needed here: #569's 38cf1e55c (`adopt()` and a start take over what a stopped daemon left) and #566's 3dc4d9fc1 (the linger goes with each Want).
- Still to come: #556's 34c21683e, a plugin for the Nix 2.31 of nixos-26.05; row 31 requires 2.34 until then.
- Open: with niks3 and `--niks3-cache-url`, a builder still gives back unnamed an input that its own garbage collector took but niks3 does not list (Cache::lost is false for it), so the client asks the scheduler again until its reschedule-retries run out. "daemon: name any input not got when no cache can tell it was lost" changes only builders without a cache URL.
- Not tested: "daemon: name any input not got when no cache can tell it was lost" says a builder without `--niks3-cache-url` still gives a build back unnamed when its own disk is full (the out-of-space check comes before the naming in `gatherInputs`). No check covers this: the farm's full-disk tests all run with niks3. An attempt in tests/handover.nix ("gc") could not keep the consumer from starting before the store was full.
- `attach-other-limits-outputs` built alone as `checks.x86_64-linux.farm-scheduling`: its own test passes; two lost-input tests (`an_input_whose_nar_the_cache_lost_is_built_again_with_other_bytes`, `lost_input_rebuilt_with_other_bytes_reaches_its_user_on_another`) fail without `niks3-fork-pin` (as that topic's commit message says; the same check on a merge of this topic and `niks3-fork-pin` passed). Every topic below `niks3-fork-pin` has the same two failures in farm-scheduling.
- `build-trace-refusal`: this flake's checks build against nix-git.json (NixOS/nix master), so its floating test takes the refusal branch here. The other branch, a Nix with nix-fix/h1-build-traces, ran only with nix-git.json pointed at ConnorBaker/nix integration 0187a743 in a commit made to test it, not in this branch's checks.

Upstream `main` at `f2f5acd8` is merged into this branch after merge 46 ("Merge upstream main"), with the base below unchanged. That merge drops this side's forms of three changes upstream merged as its own: `integ/nar-fetcher-fail-session-together`, `integ/nar-fetcher-record-once` and `integ/call-test-interrupt-race` (their rows stay in the table, as merged before it; the merge message says what of each is kept). Topics 47 onward that need upstream's newer code sit on `f2f5acd8` ("Stacked on" says so).

Upstream `main` at `a40124f4` is merged after merge 58 ("Merge upstream main a40124f4"), with the base below unchanged. No topic is upstream at `a40124f4` (no patch-id of a topic commit matches one of upstream's new commits, and none of upstream's new commits does what a whole topic does), so every row stays. Upstream's e2e tests now run their commands through an agent on vsock instead of ssh; that merge moves this branch's harness onto the agent. The topic branches alone still use ssh, as upstream did at their bases.

Upstream `main` at `daebb553` is merged after merge 72 ("Merge remote-tracking branch 'origin/main' into integration"), on top of the landing merge, with the base below unchanged. It brings 1.0.1 (#551 to #554) and Nix 2.37 (#573). `derivation-options-header` (row 70) is upstream there in another form, whose text that merge takes; its row stays. Upstream's niks3 bumps (#545, #553) come through the fork: the pin (row 43) moved to `79946e6f`, which merges the niks3 that upstream `main` pins, and is upstream's again since (see Reverts).

Upstream `main` at `66f5e10e` is merged after merge 72 too, on top of that, with the base below unchanged. It builds the plugins for the Nix releases of nixos-26.05 from that nixpkgs (#575). There are fewer of them here than upstream, as this branch needs Nix 2.34.

Base `main` commit: `01cabbdb45165d355cae4e0c16053d0581dfba71`

## Merged branches

| Merge order | Branch | Head sha merged | Stacked on | Why stacked | Description | Upstream PR |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `client-lazy-output-lookup` | `d8c9c77592cec87aa266e1e43a63a552be7ef361` |  |  | Look up an input's outputs when the walk first reads them (superseded by #563, see Reverts) |  |
| 2 | `lost-input-recovery` | `a8b3c4631afbd14950582f544be02cae64e8795a` |  |  | Recover inputs the cache lost: refetch with a fresh narinfo, name a missing input only if the cache lost it, give the job back, build the producer for hook jobs |  |
| 3 | `single-node-takeover` | `f3f831ad4046fe025410f6cb642d9143f01dc3e5` |  |  | A single node's next generation takes over its socket on reload instead of draining |  |
| 4 | `eval-store-query-missing` | `e2f795d3b2fac22813e1ccf38b7420f0bf920c3d` |  |  | Pass the evaluation store through queryMissing (Nix PR 16433); flake builds the plugin against the farm Nix |  |
| 5 | `max-jobs-sighup` | `e9a6533f87f06eebbf6ef9c0bded0a6310899f75` |  |  | Read nix's max-jobs again on SIGHUP |  |
| 6 | `farm-cutoff-tests` | `d0e0922c69e4691905f50a1ec840618bfc524eca` |  |  | Farm tests: builds kept through drains, kills and cut-offs |  |
| 7 | `drain-waits-for-uploads` | `56b00f1e01d1d73800fae2b34ff9f14cea90b8ac` | `single-node-takeover` |  | Uploads in flight land before a draining builder exits |  |
| 8 | `reschedule-unreached-worker` | `dd0ac896a2062cf3eb09d0ae334dacf947c9f228` |  |  | Place a build elsewhere when its worker was not reached |  |
| 9 | `follow-broken-stream` | `c620f26e63ccec05cc3bb16d37b759a9fbb71265` | `reschedule-unreached-worker` |  | Keep a build whose stream broke and follow it again |  |
| 10 | `upload-resend-missing` | `c9cebbb57eb2237c956b9359ad2103ad795db5ef` |  |  | Count an upload from when a builder takes it; resend only what is missing |  |
| 11 | `keepalive-tests` | `fec76c600b012faa4de468f9bb15a78cda9ce4d7` | `max-jobs-sighup` |  | Tests: a vanished client's builds end; a client notices a vanished daemon |  |
| 12 | `balancer-reset-broken-stream` | `18e97e5102ea195afa743822c7d2209a4e4a426e` | `upload-resend-missing` | uses cutOff() from upload-resend-missing (does not build without it) | Take a balancer's reset for a broken stream (the classification is taken out again, see Reverts; its retry-test and that test's other cases stay) |  |
| 13 | `farm-test-split` | `fd267825d93842f69b59358a7cd33f67909e4607` | `lost-input-recovery`, `max-jobs-sighup`, `farm-cutoff-tests`, `drain-waits-for-uploads`, `follow-broken-stream`, `upload-resend-missing` | moves the farm tests of each topic it is stacked on | Split the farm VM test into three checks (moves the tests of the topics it is based on) |  |
| 14 | `dispatcher-session-tests` | `783a3c4637d5cbf7158297c29bdae8ac8b70318c` | `max-jobs-sighup` | its test sends Load.max_jobs from max-jobs-sighup (does not build without it) | Dispatcher tests: a builder's old and new sessions |  |
| 15 | `build-leases` | `09e565a139bab53a953194fa17225ab6641fb019` | `dispatcher-session-tests` | its dispatcher tests use the fixture of dispatcher-session-tests (does not build without it) | Leases: the scheduler keeps builds for a lease carried by id until Release; client settings; lease VM checks; its dispatcher tests (linger cap, revokes waited for) |  |
| 16 | `image-daemon-check` | `3809654c71b1ab151fb807cf06f2ddffbd551260` | `build-leases` | its check sits in the attribute set the lease checks added | A check that builds the images' daemon against nixpkgs' Nix |  |
| 17 | `integ/daemon-floating-ca` | `01bef60c4b227e49b7735c66a6e9cdbee4438309` | `farm-test-split` |  | Build floating content-addressed derivations; offer the system features nix-daemon builds with; farm-ca and floating checks | PR 260 (closed; offered in PR 562, in another form) |
| 18 | `disk-full-give-back` | `5c22111d73dcd23cdb21030c2e09b1107defd716` | `balancer-reset-broken-stream`, `farm-test-split`, `build-leases` | balancer-reset-broken-stream: extends its retry classification; farm-test-split: its tests are in scheduling.rs; build-leases: changes option lines next to the lease options | Give a drv back when out of space; answer for a full disk; drop --min-free and low_disk (both are back, see Reverts) |  |
| 19 | `field-8-compat` | `9bc27ae367643efb56d6865e87b6bfe83818b1d5` | `build-leases` |  | Read and send the refused assignment as Want field 8 too (wire compatibility with older clients/schedulers) |  |
| 20 | `publish-failure-avoid` | `86efd3fd5752a5b145b179159de3b0c451d1eadc` | `farm-test-split` |  | Keep a builder that cannot publish out of the way |  |
| 21 | `pass-clang-tidy` | `10fd7b96491f58ce300f4d9bd27d6c96c18e6b73` | `disk-full-give-back` | restores the include disk-full-give-back's option removal took (`<algorithm>` in options.cc, which upstream has too: it stays now that the option is back) | Pass clang-tidy after the 2026-11-17 rebase |  |
| 22 | `cutoffs-follow-upstream` | `0874987ca551b1ea6dd9c14b6f7d00e33d25c2f0` | `farm-test-split` |  | Cutoffs tests follow upstream renames |  |
| 23 | `tunnel-takeover-test` | `e6523553b6ab18c1d0dca30f81030d5b8cb0e869` | `single-node-takeover` |  | Test: tunnels across a takeover |  |
| 24 | `nix-master-compat` | `cd2534e559b2f8a38d77bc2bd8447dfd869d5008` | `farm-test-split`, `build-leases` | farm-test-split: cutoffs.rs; build-leases: fixes the lease client lines for clang-tidy | Pass clang-tidy against Nix master; pause nix-daemon workers by unit |  |
| 25 | `integ/nar-fetcher-fail-session-together` | `1b940069454dbe8bf727b831d82073e3dddf6031` |  |  | Fail a NAR session's paths together (upstream merged its own form after this base) | PR 346 (merged, reworded) |
| 26 | `keepalive-test-ports` | `244cb553414983e39a70c93c7cd50ab38a2fe0e2` | `keepalive-tests` |  | Keepalive tests' daemons pick their own ports; the daemon keeps its --listen port to itself |  |
| 27 | `integ/nar-fetcher-record-once` | `f24e3150cbfe93a183f3ed841400570688c68553` |  |  | Ask for a path recorded twice only once (upstream merged its own form after this base) | PR 337 (merged, reworded) |
| 28 | `query-missing-batch` | `091c5969d30e8151379ac03e7619c9af15fd6542` | `eval-store-query-missing`, `keepalive-test-ports` | eval-store-query-missing: batches that topic's queryMissing walk; keepalive-tests: uses its test daemon helper | queryMissing asks validity in batches; untrusted clients keep the output map off the tunnel; drop the pre-QueryMissing fallback (the walk's cache of output maps is taken out again, see Reverts) |  |
| 29 | `lazy-grpc-load` | `4d66a53ad0513a5b8e90339daea81ea0bf37ef6e` | `keepalive-tests`, `nix-master-compat` | keepalive-tests and nix-master-compat: changes channel and store code lines they added | Load gRPC only when a grpc:// store is opened |  |
| 30 | `remove-unused-code` | `23d6f875cde185459418c9651c6d4fe3ba92c4d0` | `lazy-grpc-load` |  | Remove unused code and includes |  |
| 31 | `require-nix-2-34` | `61c8b40ba8503609d2ca3ca85300ab7d0d267cfb` | `query-missing-batch`, `lazy-grpc-load` | removes compatibility branches query-missing-batch and lazy-grpc-load added | Require Nix >= 2.34 |  |
| 32 | `latest-placement-id` | `5496bdfa9f8aa692fb7e8c5d79c5816e7e618ba4` | `reschedule-unreached-worker`, `dispatcher-session-tests` | reschedule-unreached-worker: Builder::callEnded; dispatcher-session-tests: the dispatcher test fixture (does not build without either) | Name the latest placement of a build placed here again |  |
| 33 | `givers-in-turn-test` | `f5d1fb82448d926c0e29c6c2ecd655689ac178a9` |  |  | Test: a drv given back again and again goes to its givers in turn |  |
| 34 | `build-log-whole-test` | `048d7593fcf294dc13f3dae4f3644f93a2f7d9af` |  |  | Test: a build log of several GetBuildLog messages arrives whole |  |
| 35 | `topo-sort-prefetch-absent` | `ea2f3d0a669fd9322e0c6f939331c2044822f1b0` | `query-missing-batch` |  | Take a path the topoSortPaths prefetch left out as absent |  |
| 36 | `integ/call-test-interrupt-race` | `1b99c4848d4c39cc5649cf44966456920df60b35` |  |  | Race interrupts against calls in flight (upstream merged its own form after this base) | PR 345 (merged, reworded) |
| 37 | `integ/tests-event-waits` | `76d2de3a86ec354410522d29cfdc08a8d00b3a94` | `integ/daemon-floating-ca`, `disk-full-give-back`, `field-8-compat`, `publish-failure-avoid`, `tunnel-takeover-test`, `keepalive-test-ports`, `latest-placement-id` | rewrites the waits in the tests of every topic it is stacked on; field-8-compat and latest-placement-id because it rewrites their dispatcher tests | Tests wait on events without deadlines (71 commits). Contains 9 commits that touch src/: daemon closes idle tunnels at a hand-over (c1660707), takes the tunnels' address once they exist (7eca99c3), stops the tunnels before the server at a takeover (cbcb848e), hand-over as its own step (013f16f7), builder counts a call's wait (eea52c78), push wait without cancel polls nothing (71ccb680), every niks3 wait takes a cancel function (1be42349), one daemon-probe patience constant (56680719), and comment-only changes in sd-notify.hh/takeover.hh (cdc95413) |  |
| 38 | `oidc-config-outside-main` | `0840a433ebe829add2ae05eb32bd4682265cfa18` |  |  | Load the OIDC config outside main (clang-tidy complexity) |  |
| 39 | `takeover-placements` | `22d450c2b8d67f3f3fff5f9b5e23a27f9df59398` | `integ/tests-event-waits` | integ/tests-event-waits: its tests use the event waits (and that base has latest-placement-id and field-8-compat, whose Want field 8 and placement ids its tests use) | After a takeover: a build running where another scheduler placed it takes no slot; settle a placement nobody claims from the node's own store |  |
| 40 | `cancelled-retry` | `000f8f808c2890186a892f60c2822841172d1ac5` | `balancer-reset-broken-stream`, `integ/nar-fetcher-fail-session-together` | balancer-reset-broken-stream: the same retry classifier; integ/nar-fetcher-fail-session-together: the NAR fetcher's retry | Retry a call a daemon's shutdown cut with "CANCELLED" |  |
| 41 | `attach-other-limits-outputs` | `9a31f00785898de55de33e10e109d5671efe0735` | `integ/tests-event-waits` | farm-test-split: its test is in scheduling.rs; integ/tests-event-waits: its test uses the event-wait helpers (retry with units, wait_unit_done) and does not compile without them | A caller attached with other limits gets the outputs the build made |  |
| 42 | `fetchnars-resume` | `3127ad07b6e5fa3c58504e2c7c0fb7eecffc1d36` | `integ/tests-event-waits`, `cancelled-retry` | integ/tests-event-waits: extends the tunnel-takeover test as rewritten there; cancelled-retry: the NAR fetcher's retry | Resume a NAR fetch where the stream was cut off; retry budget anew; refuse a different NAR; tests (the offset and the NAR hash on the wire are taken out again, see Reverts) | PR 574 (open, its own form) |
| 43 | `niks3-fork-pin` | `abb72da3915b0f09e1d2ed30c183dae0b9b07209` |  |  | flake: niks3 from the fork, at its lost-NAR fix (the pin has moved, see Reverts) |  |
| 44 | `scheduler-uncap-max-jobs` | `b453aa8a0a10d0a25d812e8b89a236685596c5b6` | `pass-clang-tidy`, `require-nix-2-34`, `oidc-config-outside-main` | require-nix-2-34: uses the Nix >= 2.34 settings API; oidc-config-outside-main and pass-clang-tidy: clang-tidy passes on this branch only with both (main()'s complexity; options.cc includes and builder-test fixes) | Take max-jobs as stated, and rank free slots exactly |  |
| 45 | `greet-with-drain` | `4f9a9ed2dcad994d05f5af077278a47bf681cd13` | `takeover-placements` | changes takeover-placements' greet path | Greet with the drain in the same message as the Hello |  |
| 46 | `greeter-stop-before-finalize` | `99c8b4566b161765ad9bce9ec7460ce612f92f88` | `keepalive-test-ports` |  | Tests: stop the greeter before the interpreter finalizes |  |
| 47 | `target-validity-batch` | `5dbb313a79d74b48b54f3943bb9181d1a529ce15` | `topo-sort-prefetch-absent` | changes its test in query-missing-client.cc (and query-missing-batch's transfer.cc, which that topic is stacked on) | Ask the validity of store-path targets in one batch |  |
| 48 | `farm-admission-by-machines` | `98747b94f6b5cbae8d0396cdafe6cc356b9a7f51` | `scheduler-uncap-max-jobs`, `greet-with-drain` | scheduler-uncap-max-jobs: changes its slot ranking (scheduler.hh, coordinator.cc, options.cc, scheduler-test.cc, keepalive-test.py); greet-with-drain: changes its greet path (builder.cc, dispatcher-test.cc) | Admit a farm's builds by what its machines can build |  |
| 49 | `build-client-session-name` | `c2c3f02565a50adae74b210cff8ce842490ccc1d` | `integ/daemon-floating-ca` | changes its daemon setup in main.cc | Name a build's client session to the nix-daemon |  |
| 50 | `call-test-interrupt-comment` | `27fecec3c4708ca14205e9bc7f28ac0a2bd0ea56` | upstream `main` `f2f5acd8` | changes upstream's interrupt-race test in call-test.cc | Tests: say why interrupts race calls in flight |  |
| 51 | `push-test-without-clock` | `332b538beda51801af9fc747f2f78f56a4b12ff7` | upstream `main` `f2f5acd8` | changes upstream's push-test.cc and its meson.build entry | Tests: find a build log waiting on the child without a clock |  |
| 52 | `lost-input-rebuild-hold-test` | `cc6940796dcb58e58d5986f8c5886d69ffe9bb51` | `integ/tests-event-waits` | changes the lost-input farm tests (scheduling.rs, helpers.rs, cutoffs.rs, farm.nix) as rewritten there | Tests: hold a lost input's rebuild until both its users missed it |  |
| 53 | `revoke-handed-over-build` | `9d2db0620eccacaa32a957f98fbedd359a8f7f12` | `attach-other-limits-outputs`, `greet-with-drain` | attach-other-limits-outputs: changes its builder.hh and builder-test.cc; greet-with-drain: its builder test sends through greet-with-drain's SendFn (a batch of WorkerMsgs), and it changes takeover-placements' handover and dispatcher tests, which greet-with-drain is stacked on | Revoke a handed-over build once no call waits for it |  |
| 54 | `build-log-drop-outside-stderr` | `b9008fcc508eba837b28e700e287ee3c366b9a2b` | `push-test-without-clock` | its test is the push test rewritten there | Drop a build log without holding the queue across stderr |  |
| 55 | `vm-test-running-time-bound` | `4942ab4d89ef3d7f21c26bba5f25ac3e591c02ce` | `integ/tests-event-waits` | changes the wait helpers in tests/lib/waits.nix as rewritten there | Tests: bound each VM test by the time it runs |  |
| 56 | `revoked-counted-once` | `8c81002b512b8b309cb8988767646c53655739bd` | `revoke-handed-over-build` | fixes its double count of a revoked build: changes its revoke accounting in builder.cc, builder.hh and main.cc, and its builder-test.cc | Count a build a revoke ended once |  |
| 57 | `bench-latency-step-counts` | `5914a72f7661aa11c7ead5dc1052d9d090dbc092` | `vm-test-running-time-bound` | changes tests/latency-test.nix as rewritten there, and the latency e2e test as `integ/tests-event-waits` under it left it | Tests: bench-latency asserts round-trip steps (RPCs by method, paths asked, connections), not wall time; the daemon counts the paths QueryPathInfos requests name |  |
| 58 | `takeover-liveness-to-main` | `5ad4b1c986b940641726691ef3246454f7c4ec57` | `revoked-counted-once` | changes single-node-takeover's takeover handshake (takeover.cc, takeover.hh, takeover-test.cc) and the serve loop and handover tests as later topics left them (main.cc, handover.rs: tests-event-waits, revoke-handed-over-build, revoked-counted-once) | Takeover: the main process watches every older generation itself; a handed-over generation exits once drained, unless its successor predates that (rollback); sessions expire while draining; --session-ttl (taken out again, see Reverts) |  |
| 59 | `farm-name-lost-inputs` | `86ebac8dc4d7ef4dc895aadf9c75c79572c49e70` | `integration` `addfe736` | changes the naming `lost-input-recovery` added (main.cc gatherInputs, cache.hh); its test is a new part of tests/handover.nix and handover.rs, on the e2e harness as integration has it after the upstream `a40124f4` merge | Name any input a builder could not get when no cache can tell it was lost (handover-gc) |  |
| 60 | `farm-hold-planned-inputs` | `d4950b6128afc0156338f57bc9586eb2dd10c3bc` | `farm-name-lost-inputs` | its tests extend that topic's handover-gc part | Hold for the client's session the paths its planning queries were told are present; check them again once held; evict query-only sessions first |  |
| 61 | `vm-test-units-notify` | `e0be9021d1f25c6d0b271d52b3b8692aa250740a` | upstream `main` `a40124f4` | changes the VM test's hand-written daemon units as upstream has them at `a40124f4` | Tests: the VM test's hand-written daemon units are Type=notify, active once the daemon listens | PR 390 (closed) |
| 62 | `client-unfollow-bounced` | `49ee622cc42ef1c61795c21e203f5374f679fb72` | `integration` `addfe736` | changes the client's bounce handling (build.cc, executor.hh, store.hh, new bounce.hh) and its unit tests; its VM check `bounce` (tests/bounce.nix, tests/e2e/bounce.rs) runs its node with a niks3 cache and no substituter, so the worker gives the input it lost back unnamed also with `farm-name-lost-inputs` merged | Client: a bounced job it does not want again is cancelled, not left placed for it, unless its build may go on (a broken stream, a handover, another call building it) |  |
| 63 | `wait-port-listening` | `767f4fc8130fc3011db272a08430370a0ce7477c` | upstream `main` `a40124f4` | changes upstream's tests/e2e/harness.rs and lifecycle.rs, whose waits integration has without a deadline | Tests: find a port open only when something listens on it |  |
| 64 | `takeover-test-wait-grandchild` | `4b888f82e9f36fe0514d2eb664f7305d6e903b7e` | `integration` `4ffd5d0c` | changes tests/takeover-test.cc, which upstream `main` does not have (no takeover code there) | Tests: a reload's daemon in takeover-test holds none of the test's offer, so the next offer of the test process binds its name |  |
| 65 | `daemon-stderr-own-threads` | `ce0432e4cec5828d39cfbeca6da1a397bafe051f` | `integration` `addfe736` | changes the push child's stderr handling and its test as `push-test-without-clock` and `build-log-drop-outside-stderr` left them (push.hh, push-test.cc) | Daemon: write log lines to stderr from a thread of their own; copy the push child's stderr to ours from its ack reader, and stop at what the pipe held once the child is reaped |  |
| 66 | `client-bounce-residuals` | `6c08d5100390c7b5d6aa06a5e85f7e4d1c78850b` | `integration` `4ffd5d0c` | changes the client's bounce handling (bounce.hh, build.cc, executor.hh, store.hh), marks the daemon's BuildDerivation answers (main.cc, new src/build-answer.hh, listed in nix/packages/nix-grpc-store.nix for the plugin), and extends the unit tests and the VM check `bounce` | Client: cancel a job given back for an input this run has done; tell a worker's answer from a broken stream by a mark the worker sets |  |
| 67 | `vm-tests-wait-listening` | `138ad2440f8d37c6e224ca88f630d262b6887e73` | `integration` `f896337a` | changes tests/lib/waits.nix and the VM tests that wait with it, which upstream `main` does not have (its tests use the driver's `wait_for_open_port`) | Tests: wait for a VM's port until something listens on it |  |
| 68 | `log-time-without-tz-lock` | `2ea9de0bfa114c0241e79472db0c5f8c129fde03` | `integration` `18fdbe55` | its test is in tests/logfmt-test.cc, which `daemon-stderr-own-threads` adds and upstream `main` does not have | Logging: format a line's time without glibc's time-zone lock, so that a child of fork whose parent held that lock can log |  |
| 69 | `startup-line-idle-bound` | `22de7279ce903006ec98562ea0f5fea4f8a77141` | `integration` `18fdbe55` | changes tests/testdaemon.py, its callers and stalled-stderr-test.py, which upstream `main` does not have | Tests: end the wait for a daemon's startup line once every thread of the daemon sleeps with its log unchanged |  |
| 70 | `derivation-options-header` | `8a2d2e4130e8a62244db31d672a437d7ecd5d1b8` |  |  | Detect NixOS/nix master's nix/store/derivation/options.hh and derivation::optionsFromStructuredAttrs (moved from derivation-options.hh on 2026-11-23), so the plugin builds against that Nix and the older one | PR 573 (merged, its own form) |
| 71 | `query-missing-client-tidy` | `51b5de526375689147b152c039e988a343ccdd27` | `target-validity-batch` | changes query-missing-client.cc lines from that topic and `topo-sort-prefetch-absent` under it | query-missing-client passes clang-tidy against a Nix with pull request 16433, where its tests are compiled |  |
| 72 | `build-trace-refusal` | `51b6078afbda1583e3e9e81afacd75f54505a317` | `integ/tests-event-waits` | changes staleTrace (integ/daemon-floating-ca under it) and the floating test as that topic left it | The floating test of a rebuild over a stale build trace expects what the node's nix-daemon does: Nix master's refusal, given back, or nix-fix/h1-build-traces' replaced trace; staleTrace's reading of the refusal, with a unit test |  |

`build-client-session-name` is merged a second time after merge 61, at the head row 49 names, which adds `Type=notify` to its recorded daemon units and keeps its nix-daemon recorder alive across a refused connection. Its first merge (49) took `1b3840b7de501dcb9d139f48bd44b7e325b696e7`.

27 of the 73 topic merges resolve overlaps (21 of the first 46, `farm-admission-by-machines`, `takeover-liveness-to-main`, `wait-port-listening`, `daemon-stderr-own-threads`, `derivation-options-header` and `build-trace-refusal`), and so do all four upstream merges.

The `integration: describe the merged branches` commit only adds or updates this file and `maintainers/integration-status.sh`.

`maintainers/integration-status.sh [<integration commit>]` checks this file against that commit's history: the base is in `origin/main`; each merge above the base but the landing merge is the next row, upstream `main` merge or second merge named above, at the head named for it, and nothing named lacks its merge; each upstream `main` merged is in `origin/main`; every other commit above the base is an `integration: describe the merged branches` commit that changes only this file and the script, or a commit whose subject is listed under "Reverts" below. The landing merge is the merge whose first parent is the one named above; its second parent must hold the upstream `main` named there (which must be in `origin/main`) and every head under "Drafts" and "Other heads", and each merge on its first-parent line above that upstream `main` must take only commits one of them holds. Each row's and each draft's head must be its branch's `fork` tip, except a row whose branch is a draft; a local branch elsewhere is only noted (fetch first; it does not use the network). It exits 1 on any difference. The script checks only that what this file names is held; it does not check that the "Drafts" table is complete or that the landing's upstream `main` is current. Both are checked at each landing, outside the script: the table against the open drafts listed by `gh pr list --repo Mic92/nix-grpc-store --author ConnorBaker --state open`, and the "Landing merge upstream `main`" commit (`9b62e79c` at this landing) against `origin/main` after a fetch.

## Reverts

Commits on this branch itself that take part of a merged topic out again, and those of no topic that are also on an open pull request. The topic's row stays in the table, as merged, and says what was taken out; the topic branch is not changed. Each is listed here by its subject, as `- <subject in backticks>: <what it takes out>`.

- `client: a broken stream is "Stream removed" again`: of `balancer-reset-broken-stream` (row 12), the UNKNOWN or INTERNAL "RST_STREAM" / "Socket closed" case of `streamBroken()` and the two retry-test assertions that held it; retry-test now asserts that those two statuses are no broken stream. `streamBroken()` is upstream's again. The "out of space" case of `cutOff()` from `disk-full-give-back` stays.
- `daemon: the low_disk unavailability is back`: of `disk-full-give-back` (row 18), its commit `5c22111d` whole: `Builder::Unavailable::lowDisk`, `nix_grpc_unavailable{reason="low_disk"}`, and builder-test and farm-sim-test with it as their second reason.
- `daemon: --min-free and its drain are back`: of `disk-full-give-back` (row 18), its commit `11384bba`: upstream's `--min-free`, the drain in `Coordinator::tick`, the module's and the helm chart's `minFree`, and upstream's farm test of the drain. The daemon's default is 0 (no drain); the NixOS module passes its own default, `10G`, and the helm chart `20G`, so a host deployed through the module takes no new builds below 10 GiB free under /nix unless it sets `minFree`. The farm test that 11384bba added (a lost drv on two workers low on disk) goes; `tests/bounce.nix` and `tests/tunnel-takeover.nix`, written without the option, and `tests/latency-test.nix`, whose disk is about 1 GiB, set it to `0`. Two test changes come with it: `tests/handover.nix`'s rollback daemon, pinned to a commit without `--min-free`, drops the flag; and upstream's low-disk farm test restarts worker1's daemon first, since its fill lives in RAM and farm-scheduling, unlike upstream's farm check, restarts no daemon before it.
- `daemon: take --session-ttl out again`: of `takeover-liveness-to-main` (row 58) and of the drafts #467 and #488, the flag, its option, its two tests and its README entry. Only `tests/bounce.nix` and `tests/handover.nix` set it; they end a session by its links and by its directory's mtime now. Sessions end an hour after their last call.
- `client: answer a build with the outputs it was asked for`: of no topic, also on #563: the client drops the outputs a build made that nobody asked it for.
- `flake: take niks3 from the fork with main merged`: of `niks3-fork-pin` (row 43), the pinned revision. The new one, `79946e6f`, is the old one with niks3 `51e30e3d` merged into it.
- `flake: take niks3 from upstream again`: of the same topic, the fork. Upstream niks3 has the lost-NAR fix in another form (its pull request 757): a path that a dead push still holds is published again only after niks3's next garbage collection has dropped that push, by default once it is 6 h old. Until then the path stays broken in the cache, and a build that needs it fails, or is asked for again until its retries run out.
- `client: take output paths from the derivations in memory`: of `client-lazy-output-lookup` (row 1) and of the draft #401, which #563 supersedes, the output maps looked up on first use, and the same maps in `query-missing-batch`'s walk (row 28). The client takes the output paths from the derivations it reads.
- `keepalive: check the accepted ping interval against the keepalive time`: of no topic, also on #563: the comment that alone tied the two numbers.
- `client: go on with a NAR download after its stream was cut`: of `fetchnars-resume` (row 42) and of the drafts #440 and #498, which #574 supersedes, the client's resume at an offset. A path cut off comes again from its start, and what comes again must be the bytes the client has. `Backoff` takes #550's form with it, and #567's `exclude()`. The offset got a path through a link that is cut each time before anything new comes; this does not.
- `proto, daemon: take the NAR offset off the wire`: of the same, the daemon's part, `FetchNarsRequest.offset`, `NarFrame.offset` and `NarFrame.nar_hash`; their numbers are reserved. A client from before this fails a path that is cut off while a daemon from after it serves the retry, and still gets the others. At an update the clients come first, then the daemons, the hub's last: the other order lets an old client fail a cut download, this one only lets a new client repeat an upload that an older builder refused, until `restart-grace` ends.
- `tests: give the healthy keepalive client time for its pings`: of the closed #457 (`keepalive-cases`), whose test this is: the limit was reckoned for the idle client only.
- `lb: open the EDS streams again within a probe of a takeover`: of no topic, also on #550: Envoy waits at most 1 s between tries, not 30 s.
- `daemon: a failed read of the machines file keeps the last machines`: of `farm-admission-by-machines` (row 48, #447), the rule of #560: a file that is removed or cannot be read no longer lifts the bound, an empty list of machines does. The rest of #560 that differs is not taken.
- `daemon: a store with no free inode drains the worker`: of the full-disk topics (`disk-full-give-back`, row 18, and #514), the rule of #557, by `LocalStore::outOfInodes` and `tooSmallFor` instead of its `room()`; a filesystem that counts no blocks is not low, as there. `minFree = "0"` turns it off, as worker2 of the farm test does.
- `scheduler: end a stream refused on a lookup thread with the refusal`: of no topic, also on #563: the client fails with the reason instead of retrying until `restart-grace` ends.
- `client: retry every CANCELLED the client did not cause itself`: of no topic, also on #563: no longer by gRPC's words.
- `client, daemon: only the longest cut of an upload is free`: of `upload-resend-missing` and the closed #415, the rule that every cut is free; the form of #567. Which failures of an upload hand the build back stays this branch's, by status code.
- `daemon: say why a derivation is missing`: of no topic, also on #550.
- `daemon: refuse --idle-timeout 0, take a listen socket that does not block`: of no topic, what #550 has and this branch's `Acceptor` lacked.
- `tests/farm: wait for the balancer before every test, remove what one left`: of no topic, also on #550.
- `logfmt: a forced exit waits for the log only while it is written`: of the log writer's topics (#444, #483, #486), the wait without end and the look every millisecond; the form of #558. Of this branch stay the plain values without colours, the start at a limit of threads, the child of a fork and `exitLogged()`. A crash waits five seconds, not one, and is raised again, so a core dump no longer has the fault's own address.
- `daemon: bound the wait for stderr after a fatal error`: of the same topics, `main()` writing its error past the writer; the form of #558.
- `daemon: allocate the push child's stdin handle before its reader starts`: of no topic, also on #558.
- `scheduler: export the gauges after a Cancel`: of no topic, also on #566.
- `scheduler: a kept build keeps its system`: of no topic, also on #566; here with one function that alone changes the index `lingering`.
- `README: say where a lease id goes, and when a release counts 0`: of no topic, also on #566.
- `client: load the plugin and its gRPC client from one output`: of no topic, also on #564.
- `daemon: fail a build whose output niks3 skips`: of no topic, also on #562, as the next two.
- `daemon: keep a content-addressed output that the cache has`: by zimbatm (#572).
- `daemon: a skipped output needs a cache that has its NAR`: a skipped output counts as published only if a substituter gives its NAR.
- `docker: bring the directory of the session roots in the image`: of no topic, also on #569, whose directory is another. Unlike there the chart goes on making it: images of this branch from 12-10 up to `0cd5c019` keep session roots there and do not bring it.
- `session-roots: log as the daemon logs`: of the session roots of #543, `nix::warn()` past the stderr writer; also on #569. The event `session_kept` is `session_roots_remove_failed`, as there.
- `tests/farm: stop the clients a failed test left`: of no topic, also on #561.
- `tests: look at each e2e filter for a test`: of no topic, also on #561.

## Pull requests merged by number

Merged into this branch after its last row above, each with the subject "Merge #<number>'s ...".

- #514 at `a9b700c620ab17a2785125fdb4b6232c692f09a6`: a worker whose disk has no inode left gives a build back. A later head than the draft's above.
- #534 at `009adeaae2b168e8a06ed7f95b4c94ecd0330b33`: a missing input is named only if the cache lost it, in place of #469's form.
- #542 at `b2a4bd201dd2879aba456da27752a9a37cf814da`: a derivation is fetched once more on a fresh nix-daemon connection.
- #543 at `9d8596477319e2f5a2f4af097e4c9630c1840517`: session roots are links on disk, without a nix-daemon connection each. Closed; #569 is its later form.

## Commits made here

The 58 commits up to `754420f620802f792d6a081998ed7d3b5cabb17d` that no list above names; later pull requests may hold them in another form.

- The session roots of #543: what a hold, a removal, an expiry and another generation do to one directory, a state directory that cannot be used, and tests that relied on a connection for each session (37).
- A worker with a full disk, and inputs or derivations the cache lost: #469, #514, #534, #542 (13).
- The farm tests share one cluster: what one leaves behind must not fail the next (7).
- `client: read the output map from the derivation alone` (1).
