"""Protocol compatibility checks for Python's implementation of C# wire rules."""
import base64
import hashlib
import unittest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from chat import make_key

class ProtocolTests(unittest.TestCase):
    def test_key_is_pdkdf2_sha256_with_csharp_salt(self):
        actual = make_key('test-passphrase', 50000)
        expected = hashlib.pbkdf2_hmac('sha256', b'test-passphrase', b'LanChat-v1-port-50000', 210000, 32)
        self.assertEqual(actual, expected)
    def test_aesgcm_cipher_equals_ciphertext_plus_16_byte_tag(self):
        key = make_key('test-passphrase', 50000)
        sender, receiver, mid = 'a'*32, 'b'*32, 'c'*32
        nonce = bytes(range(12))
        text = 'Hello from C# / Python 🌐'.encode('utf8')
        aad = f'{sender}|{receiver}|{mid}'.encode('utf8')
        encrypted = AESGCM(key).encrypt(nonce, text, aad)
        self.assertEqual(len(encrypted), len(text)+16)
        transmitted = base64.b64encode(encrypted).decode('ascii')
        self.assertEqual(AESGCM(key).decrypt(nonce, base64.b64decode(transmitted), aad), text)
    def test_tamper_is_rejected(self):
        key=make_key('test-passphrase',50000)
        nonce = bytes(range(12))
        p = AESGCM(key).encrypt(nonce, b'private test', b'a|b|c')
        with self.assertRaises(Exception):
            AESGCM(key).decrypt(nonce, p, b'a|b|other')

if __name__=='__main__': unittest.main()
