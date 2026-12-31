"""
Signing in with the customer's own identity provider (Entra ID, Okta, Keycloak...), for every product we sell.

It depends on no other package here, so a product outside this repository can install it alone.
"""

from hgraph_sign_in.browser import BrowserSignIn, Person, sign_in_from_env
from hgraph_sign_in.tokens import TokenError, TokenServiceError, TokenVerifier

__all__ = ("BrowserSignIn", "Person", "TokenError", "TokenServiceError", "TokenVerifier", "sign_in_from_env")
