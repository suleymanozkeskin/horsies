Certificates of the tests that connect to a server with TLS. They protect nothing.

- `authority.pem`: the authority that signed `server.pem`.
- `other_authority.pem`: an authority that signed nothing here.
- `server.pem`, `server.key`: the certificate of the test server, for the host name `pg.test`.

They are valid for 100 years. The keys of the two authorities are not kept: to change one file, make all of them again.
