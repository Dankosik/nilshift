# Contributing to nilshift

Thank you for contributing to nilshift.

Start with the [Contributing guide](docs/development/contributing.md) for the full design, branch isolation, testing, and mutation-review standards.

## Quick workflow

1. Install the pinned toolchain and code generators:

   ```sh
   mise install
   just tools
   ```

2. Develop on an isolated branch from `origin/main` (keep `main` read-only).

3. Run the verification suite before opening a pull request:

   ```sh
   just check
   ```

4. For changes affecting PostgreSQL, JetStream, OIDC, or template adoption, also run the relevant integration tests (requires Docker):

   ```sh
   just test-integration-shard <shard>
   ```

5. Review [SECURITY.md](SECURITY.md) before reporting security issues — never open a public issue for vulnerabilities.
