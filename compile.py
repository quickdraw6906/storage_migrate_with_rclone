#!/usr/bin/env python3
import sys
import os
import shutil
import compileall
import unittest

def compile_project():
    print("Compiling Python source files to bytecode...")
    success = compileall.compile_dir("src", force=True, quiet=0)
    test_success = compileall.compile_dir("test", force=True, quiet=0)
    if os.path.exists("migrate"):
        os.chmod("migrate", 0o755)
    if success and test_success:
        print("Compilation successful.")
    else:
        print("Compilation encountered warnings or errors.", file=sys.stderr)
        sys.exit(1)

def run_tests():
    compile_project()
    print("Running unit test suite...")
    sys.path.insert(0, os.path.abspath("."))
    loader = unittest.TestLoader()
    suite = loader.discover("test")
    runner = unittest.TextTestRunner(verbosity=1)
    result = runner.run(suite)
    if not result.wasSuccessful():
        sys.exit(1)

def clean():
    print("Cleaning compiled bytecode and temporary files...")
    for root, dirs, files in os.walk("."):
        for d in dirs:
            if d == "__pycache__":
                shutil.rmtree(os.path.join(root, d), ignore_errors=True)
        for f in files:
            if f.endswith(".pyc"):
                try:
                    os.remove(os.path.join(root, f))
                except OSError:
                    pass
    shutil.rmtree("dist", ignore_errors=True)
    print("Clean complete.")

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "compile"
    if cmd in ("compile", "all", "build"):
        compile_project()
    elif cmd in ("test", "tests"):
        run_tests()
    elif cmd == "clean":
        clean()
    elif cmd in ("help", "-h", "--help"):
        print("Usage: ./compile.py [compile|test|clean|help]")
    else:
        print(f"Unknown target '{cmd}'. Usage: ./compile.py [compile|test|clean|help]")
        sys.exit(1)

if __name__ == "__main__":
    main()
