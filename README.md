# What we released

Two files for each version: what is in it, and our signature over exactly those bytes. GitHub does not have
the key that signs. To check one (OpenSSL 3):

    openssl pkeyutl -verify -rawin -pubin -inkey novitora-2026-1.pem -in <version>.json -sigfile <version>.json.sig

`files` holds the checksum of each file as npm, PyPI or RubyGems states it, and `commit` the source it was built from. NuGet puts a
signature of its own into each file: ours is the checksum without it, the `contentHash` in your packages.lock.json.
At Maven Central each file also has a PGP signature of ours beside it, by the key 0DC3E3AD27CF77D6E44AAD9B1B3F0FE5A46E471D.
