"""Synthetic offline regressions for read-only candidate decoding."""
import unittest

from eth_abi import encode
from eth_account import Account
from eth_account.messages import encode_typed_data
from eth_utils import keccak

import pending_signal_decode as decoder

ORDER = '(uint256,address,address,uint256,uint256,uint256,uint8,uint8,uint256,bytes32,bytes32,bytes)'
TYPES = ['bytes32', ORDER, ORDER+'[]', 'uint256', 'uint256[]', 'uint256', 'uint256[]']
EXCHANGE = '0x' + '12' * 20
FIELDS = [('salt','uint256'),('maker','address'),('signer','address'),('tokenId','uint256'),
          ('makerAmount','uint256'),('takerAmount','uint256'),('side','uint8'),
          ('signatureType','uint8'),('timestamp','uint256'),('metadata','bytes32'),('builder','bytes32')]


def signed_order(seed, side, making, taking, token=123, signature_type=0):
    # Deliberately synthetic test signing material, never a production key.
    account = Account.from_key(bytes([seed]) * 32)
    values = [seed, account.address, account.address, token, making, taking, side,
              signature_type, 1234567890000, bytes(32), bytes(32)]
    message = encode_typed_data(full_message={
        'types': {'EIP712Domain': [{'name':n,'type':t} for n,t in
            [('name','string'),('version','string'),('chainId','uint256'),('verifyingContract','address')]],
            'Order':[{'name':n,'type':t} for n,t in FIELDS]},
        'primaryType':'Order',
        'domain':{'name':'Polymarket CTF Exchange','version':'2','chainId':137,'verifyingContract':EXCHANGE},
        'message':dict(zip((n for n,t in FIELDS),values))})
    signature = account.sign_message(message)
    return tuple(values+[signature.signature]), '0x'+signature.message_hash.hex()


def calldata(taker, makers, ceiling, fills, taker_fee=13, fees=None):
    selector=keccak(text='matchOrders('+','.join(TYPES)+')')[:4]
    return '0x'+(selector+encode(TYPES,[bytes(32),taker,makers,ceiling,fills,taker_fee,
                                        fees if fees is not None else [7]*len(makers)])).hex()


class DecodeTests(unittest.TestCase):
    def test_activity_bridge_preserves_multiplicity_and_exact_transaction(self):
        taker,_=signed_order(1,0,2000000,4000000)
        maker,_=signed_order(2,1,4000000,2000000)
        c=decoder.decode_call(calldata(taker,[maker,maker],2000000,[2000000,2000000]),EXCHANGE)
        tx='0x'+'a'*64
        p={'transactionHash':tx,'proxyWallet':maker[1],'conditionId':c['condition'],
           'asset':'123','side':'SELL','size':'2','price':'0.5'}
        self.assertEqual(decoder.match_activity(p,c,tx)['status'],'ambiguous')
        p['size']='4'
        match=decoder.match_activity(p,c,tx)
        self.assertEqual(match,{'status':'unique','legs':[0,1]})
        self.assertEqual(decoder.match_activity(p,c,'0x'+'b'*64)['status'],'transaction_mismatch')
        p['price']='0.5000001'
        self.assertEqual(decoder.match_activity(p,c,tx)['status'],'unmatched')
        p['price']='0.5';p['size']='4.00000000000000000000000000000000001'
        self.assertEqual(decoder.match_activity(p,c,tx)['status'],'unmatched')

    def test_activity_asset_must_not_be_truncated_from_float(self):
        taker,_=signed_order(1,0,2000000,4000000)
        maker,_=signed_order(2,1,4000000,2000000)
        c=decoder.decode_call(calldata(taker,[maker],2000000,[4000000]),EXCHANGE)
        tx='0x'+'a'*64
        p={'transactionHash':tx,'proxyWallet':maker[1],'conditionId':c['condition'],
           'asset':123.75,'side':'SELL','size':'4','price':'0.5'}
        self.assertEqual(decoder.match_activity(p,c,tx)['status'],'invalid_amount')

    def test_receipt_hash_and_log_multiplicity_are_required(self):
        taker,_=signed_order(1,0,2000000,4000000)
        maker,_=signed_order(2,1,4000000,2000000)
        c=decoder.decode_call(calldata(taker,[maker],1000000,[2000000]),EXCHANGE)
        self.assertTrue(decoder.receipt_matches(c,c['legs']))
        self.assertFalse(decoder.receipt_matches(c,[c['legs'][0],c['legs'][0],c['legs'][1]]))
        altered=[dict(x)for x in c['legs']];altered[0]['order_hash']='0x'+'c'*64
        self.assertFalse(decoder.receipt_matches(c,altered))

    def test_integer_floor_and_same_side_token_rules(self):
        taker,_=signed_order(1,0,3,2)
        maker,_=signed_order(2,1,1,2)
        c=calldata(taker,[maker],2,[1],taker_fee=0,fees=[0])
        self.assertEqual(decoder.decode_call(c,EXCHANGE)['legs'][-1]['taking'],1)
        buy,_=signed_order(2,0,2,5,token=123)
        with self.assertRaisesRegex(ValueError,'token'):
            decoder.decode_call(calldata(taker,[buy],2,[1],taker_fee=0,fees=[0]),EXCHANGE)

    def test_mint_merge_amounts_and_canonical_abi(self):
        taker,_=signed_order(1,0,60,100)
        maker,_=signed_order(2,0,40,100,token=456)
        c=calldata(taker,[maker],30,[20],taker_fee=0,fees=[0])
        result=decoder.decode_call(c,EXCHANGE)
        self.assertEqual([(x['making'],x['taking'])for x in result['legs']],[(20,50),(30,50)])
        taker,_=signed_order(1,1,100,60)
        maker,_=signed_order(2,1,100,40,token=456)
        c=calldata(taker,[maker],50,[50],taker_fee=0,fees=[0])
        self.assertEqual([(x['making'],x['taking'])for x in decoder.decode_call(c,EXCHANGE)['legs']],[(50,20),(50,30)])
        for bad in [c+'00'*32,c[:-64],'0x'+('00'*4)+c[10:]]:
            with self.assertRaises(ValueError):decoder.decode_call(bad,EXCHANGE)

    def test_signature_shapes_follow_contract_including_compact_and_empty(self):
        order,digest=signed_order(3,0,100,200)
        sig=order[-1]
        compact=sig[:32]+(int.from_bytes(sig[32:64],'big')|((sig[64]-27)<<255)).to_bytes(32,'big')
        self.assertEqual(decoder.signature_status(order[:-1]+(compact,),digest),'eoa_valid')
        invalid_v=sig[:64]+bytes([sig[64]-27])
        self.assertEqual(decoder.signature_status(order[:-1]+(invalid_v,),digest),'invalid')
        self.assertEqual(decoder.signature_status(order[:-1]+(b'',),digest),'preapproval_state_required')
        other=decoder.order_hash(order,'0x'+'34'*20)
        self.assertEqual(decoder.signature_status(order,other),'invalid')

    def test_partial_complementary_uses_executed_amount_not_taker_ceiling(self):
        taker, th = signed_order(1,0,2000000,4000000)
        maker, mh = signed_order(2,1,4000000,2000000)
        result=decoder.decode_call(calldata(taker,[maker],1500000,[2000000]),EXCHANGE)
        legs=result['legs']
        self.assertEqual(result['path'],'complementary')
        self.assertEqual([(x['role'],x['making'],x['taking'],x['fee']) for x in legs],
                         [('maker',2000000,1000000,7),('taker',1000000,2000000,13)])
        self.assertEqual([x['order_hash'] for x in legs],[mh,th])
        self.assertTrue(all(x['signature_status']=='eoa_valid' for x in legs))


if __name__=='__main__': unittest.main()
