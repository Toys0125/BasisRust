"""Apply and test the companion patch in a temporary directory, without running Unity."""
import argparse
from pathlib import Path
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
NETWORKING = Path("Basis/Packages/com.basis.framework/Networking")
REFS = {
    "v56": "79aac88f38fe2366ff8cbc239742a7f419ffa409",
    "v59": "881ebff4e6ddb95edae52f385614495bc68060a5",
}


def check(repo, version):
    def source(relative_path):
        name = (NETWORKING / relative_path).as_posix()
        return subprocess.check_output(
            ["git", "--no-lazy-fetch", "-C", repo, "show", f"{REFS[version]}:{name}"]
        ).decode("utf-8-sig").replace("\r\n", "\n")

    with tempfile.TemporaryDirectory(prefix="basis-ownership-") as temp:
        root = Path(temp)
        path = root / NETWORKING / "BasisNetworkOwnership.cs"
        path.parent.mkdir(parents=True)
        path.write_bytes(source(path.name).encode())
        subprocess.run(
            ["git", "apply", "--no-index", HERE / "ownership-release.patch"],
            cwd=root, check=True,
        )
        (root / "Result.cs").write_bytes(source("BasisOwnershipResult.cs").encode())
        handlers = source("Handles/BasisNetworkGenericMessages.cs")
        start = handlers.index("    public static void HandleOwnershipRemove(")
        end = handlers.index("\n    }", start) + len("\n    }")
        (root / "Receiver.cs").write_text(
            "using Basis.Scripts.Networking;\n"
            "using Basis.Scripts.Networking.NetworkedAvatar;\n"
            "using static SerializableBasis;\n"
            "public static class Receiver {\n" + handlers[start:end] + "\n}\n",
            encoding="utf-8",
        )
        shutil.copyfile(HERE / "OwnershipTest.cs", root / "OwnershipTest.cs")
        (root / "OwnershipTest.csproj").write_text(
            '<Project Sdk="Microsoft.NET.Sdk"><PropertyGroup>'
            '<OutputType>Exe</OutputType><TargetFramework>net8.0</TargetFramework>'
            '</PropertyGroup></Project>\n', encoding="utf-8"
        )
        print(f"Checking {version} at {REFS[version]}", flush=True)
        subprocess.run(["dotnet", "run", "--project", root / "OwnershipTest.csproj"], cwd=root, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo", type=Path, help="local BasisVR/Basis repository")
    parser.add_argument("--version", choices=list(REFS))
    args = parser.parse_args()
    for version in [args.version] if args.version else REFS:
        check(args.repo.resolve(), version)
