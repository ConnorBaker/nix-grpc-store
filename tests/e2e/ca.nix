# Derivations for farm::ca and floating.
{ tag }:
let
  ca = name: script: derivation {
    inherit name;
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" script ];
    __contentAddressed = true;
    outputHashMode = "recursive";
    outputHashAlgo = "sha256";
  };
in
rec {
  # b reads the output of a, both floating.
  a = ca "ca-a-${tag}" "echo a-${tag} > $out";
  b = ca "ca-b-${tag}" "read x < ${a}; echo b-$x > $out";
  # dynamic reads the output of inner, the floating derivation that the
  # text-hashed producer outputs byte for byte.
  inner = ca "ca-inner-${tag}" "echo inner-${tag} > $out";
  producer = derivation {
    name = "ca-inner-${tag}.drv";
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" "read -r d < ${builtins.unsafeDiscardOutputDependency inner.drvPath}; printf %s \"$d\" > $out" ];
    __contentAddressed = true;
    outputHashMode = "text";
    outputHashAlgo = "sha256";
  };
  dynamic = derivation {
    name = "ca-dynamic-${tag}";
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" "read x < ${builtins.outputOf producer.outPath "out"}; echo dynamic-$x > $out" ];
  };
  # floating: slow reads dep, which the build's own connection roots.
  dep = derivation {
    name = "floating-dep-${tag}";
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" "echo dep-${tag} > $out" ];
  };
  # Inner sh, which runs until pkill lets the build end: a read of a pipe
  # it also holds open for writing, which never ends nor spins.
  slow = ca "floating-slow-${tag}" "read x < ${dep}; /bin/sh -c ': | { exec 3<>/proc/self/fd/0; read x <&3; }' ${tag}-holding; echo slow-${tag} > $out";
  nondet = ca "floating-nondet-${tag}" "read u < /proc/sys/kernel/random/uuid; echo $u > $out";
  # Fails, and its log says what nix-daemon says of another derivation's
  # stale build trace.
  liar = ca "floating-liar-${tag}" "echo \"Trying to register a realisation of 'ffffffffffffffffffffffffffffffff-other.drv^out', but we already have another one locally.\"; exit 1";
  impure = derivation {
    name = "ca-impure-${tag}";
    system = builtins.currentSystem;
    builder = "/bin/sh";
    args = [ "-c" "echo impure-${tag} > $out" ];
    __impure = true;
  };
}
