# Contribution

1. Créez une branche `feature/*` ou `fix/*` depuis `develop` (ou `main` si `develop` n’existe pas).
2. Gardez les changements ciblés et documentés.
3. Vérifiez la configuration avec `docker compose config --quiet`.
4. Installez `requirements-dev.txt`, puis lancez `ruff check producers consumers spark/jobs tests`.
5. Lancez `pytest -m "not integration"` et `python -m compileall producers consumers spark/jobs tests`.
6. Ouvrez une pull request en décrivant le changement, les risques et sa validation.
