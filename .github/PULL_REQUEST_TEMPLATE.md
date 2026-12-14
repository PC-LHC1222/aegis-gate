## Summary

Describe the architectural change, bug fix, or new capability.

## Verification Checklist

- [ ] Python unit, E2E, and chaos tests pass (`pytest --cov=aegis_gate`)
- [ ] `ruff check src tests benchmarks` and `ruff format --check` pass
- [ ] `mypy src` (strict) passes with zero errors
- [ ] TypeScript SDK builds and passes tests (`packages/sdk`: `npm run build && npm test`)
- [ ] Admin Console builds cleanly (`console`: `npm run build`)
- [ ] Documentation and `CHANGELOG.md` updated if needed
