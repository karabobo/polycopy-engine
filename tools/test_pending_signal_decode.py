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


def signed_order(seed, side, making, taking, token=123, signature_type=0, salt=None):
    # Deliberately synthetic test signing material, never a production key.
    account = Account.from_key(bytes([seed]) * 32)
    values = [seed if salt is None else salt, account.address, account.address, token, making, taking, side,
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
    def test_sell_group_uses_proceeds_minus_fee_without_accepting_buy_cash_rule(self):
        taker,_=signed_order(1,0,2000000,4000000)
        maker,_=signed_order(2,1,4000000,2000000)
        c=decoder.decode_call(calldata(taker,[maker],2000000,[4000000]),EXCHANGE)
        tx='0x'+'a'*64
        p={'transactionHash':tx,'proxyWallet':maker[1],'conditionId':c['condition'],
           'asset':'123','side':'SELL','size':'4','price':'0.5','usdcSize':'1.999993'}
        association=decoder.associate_buy_snapshot([p],c,tx,c['legs'])
        self.assertEqual(association['status'],'unique_group')
        self.assertEqual(association['legs'],[0])
        p['usdcSize']='2.000007'
        self.assertEqual(decoder.associate_buy_snapshot([p],c,tx,c['legs'])['status'],'conflict')

    def test_receipt_bound_snapshot_resolves_identical_rows_as_one_full_group(self):
        taker,_=signed_order(1,0,6000000,10000000)
        first,_=signed_order(2,0,4000000,10000000,token=456)
        second,_=signed_order(2,0,4000000,10000000,token=456,salt=22)
        c=decoder.decode_call(calldata(taker,[first,second],6000000,[2000000,2000000]),EXCHANGE)
        tx='0x'+'a'*64
        p={'transactionHash':tx,'proxyWallet':first[1],'conditionId':c['condition'],
           'asset':'456','side':'BUY','size':'5','price':'0.4','usdcSize':'2.000007'}
        self.assertEqual(decoder.match_activity(p,c,tx)['status'],'ambiguous')
        full=decoder.associate_buy_snapshot([p,p],c,tx,c['legs'])
        self.assertEqual(full['status'],'unique_group')
        self.assertEqual(full['legs'],[0,1])
        self.assertEqual(full['unallocated_legs'],[])
        self.assertFalse(full['execution_authority'])
        aggregate={**p,'size':'10','usdcSize':'4.000014'}
        self.assertEqual(decoder.associate_buy_snapshot([aggregate],c,tx,c['legs'])['legs'],[0,1])
        self.assertEqual(decoder.associate_buy_snapshot([aggregate,p],c,tx,c['legs'])['status'],'conflict')
        self.assertEqual(decoder.associate_buy_snapshot([p],c,tx,c['legs'])['status'],'ambiguous')
        self.assertEqual(decoder.associate_buy_snapshot([p,p,p],c,tx,c['legs'])['status'],'conflict')
        self.assertEqual(decoder.associate_buy_snapshot([p,p],c,tx,c['legs'][:-1])['status'],'receipt_mismatch')

    def test_receipt_group_keeps_price_disagreement_and_requires_exact_cash(self):
        taker,_=signed_order(1,0,3000000,5000000)
        maker,_=signed_order(2,0,4000000,10000000,token=456)
        c=decoder.decode_call(calldata(taker,[maker],3000000,[2000000]),EXCHANGE)
        tx='0x'+'a'*64
        p={'transactionHash':tx,'proxyWallet':maker[1],'conditionId':c['condition'],
           'asset':'456','side':'BUY','size':'5','price':'0.400000001','usdcSize':'2.000007'}
        self.assertEqual(decoder.match_activity(p,c,tx)['status'],'unmatched')
        association=decoder.associate_buy_snapshot([p],c,tx,c['legs'])
        self.assertEqual(association['status'],'unique_group')
        self.assertEqual(association['price_discrepancy_rows'],[0])
        self.assertFalse(association['execution_authority'])
        self.assertEqual(decoder.associate_buy_snapshot([p],c,'0x'+'b'*64,c['legs'])['status'],'invalid_row')
        p['usdcSize']='2.000007000000000000000000001'
        self.assertEqual(decoder.associate_buy_snapshot([p],c,tx,c['legs'])['status'],'conflict')
        del p['usdcSize']
        self.assertEqual(decoder.associate_buy_snapshot([p],c,tx,c['legs'])['status'],'insufficient_cash_evidence')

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
