# What we released

Two files for each version: what is in it, and our signature over exactly those bytes. GitHub does not have
the key that signs. To check one (OpenSSL 3):

    openssl pkeyutl -verify -rawin -pubin -inkey novitora-2026-1.pem -in <version>.json -sigfile <version>.json.sig

`files` holds the checksum of each file as npm or PyPI states it, and `commit` the source it was built from.
