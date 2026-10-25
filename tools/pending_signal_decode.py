"""Pure read-only CTF Exchange V2 candidate decoder. Never execution authority.

Pinned semantics and unverified state dependencies: docs/PENDING_SIGNAL_SOURCES.md.
No RPC, database, signing, submission or production imports are used here.
"""
from collections import Counter
from decimal import Decimal
from fractions import Fraction
from itertools import combinations

from eth_abi import decode, encode
from eth_account import Account
from eth_utils import keccak

ORDER = '(uint256,address,address,uint256,uint256,uint256,uint8,uint8,uint256,bytes32,bytes32,bytes)'
TYPES = ['bytes32',ORDER,ORDER+'[]','uint256','uint256[]','uint256','uint256[]']
SELECTOR = keccak(text='matchOrders('+','.join(TYPES)+')')[:4]
ORDER_TYPEHASH = keccak(text='Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)')
DOMAIN_TYPEHASH = keccak(text='EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)')
ORDER_FIELDS = ['uint256','address','address','uint256','uint256','uint256','uint8','uint8','uint256','bytes32','bytes32']


def order_hash(order, exchange, chain=137):
    domain=keccak(encode(['bytes32','bytes32','bytes32','uint256','address'],
        [DOMAIN_TYPEHASH,keccak(text='Polymarket CTF Exchange'),keccak(text='2'),chain,exchange]))
    struct=keccak(encode(['bytes32']+ORDER_FIELDS,[ORDER_TYPEHASH]+list(order[:11])))
    return '0x'+keccak(b'\x19\x01'+domain+struct).hex()


def signature_status(order, digest):
    maker,signer=order[1].lower(),order[2].lower()
    kind,sig=order[7],order[11]
    if not sig: return 'preapproval_state_required'
    if kind==3: return 'erc1271_state_required' if maker==signer else 'invalid'
    if kind not in (0,1,2):return 'unsupported'
    if len(sig)==64:
        vs=int.from_bytes(sig[32:],'big')
        sig=sig[:32]+(vs&((1<<255)-1)).to_bytes(32,'big')+bytes([27+(vs>>255)])
    elif len(sig)!=65 or sig[64]not in (27,28):return 'invalid'
    try: recovered=Account._recover_hash(digest,signature=sig).lower()
    except Exception:return 'invalid'
    if recovered!=signer:return 'invalid'
    if kind==0:return 'eoa_valid' if maker==signer else 'invalid'
    return 'proxy_binding_required' if kind==1 else 'safe_binding_required'


def decode_call(data, exchange, chain=137, verify_signatures=True):
    raw=bytes.fromhex(data.removeprefix('0x'))
    if len(raw)>1048576 or raw[:4]!=SELECTOR:raise ValueError('unsupported calldata')
    try:
        args=decode(TYPES,raw[4:],strict=True)
        if encode(TYPES,args)!=raw[4:]:raise ValueError('noncanonical ABI')
    except Exception as e:raise ValueError('invalid ABI') from e
    condition,taker,makers,ceiling,fills,tfee,fees=args
    if not makers or len(makers)>1000 or len(makers)!=len(fills) or len(makers)!=len(fees):
        raise ValueError('maker arrays mismatch')
    for order in [taker,*makers]:
        if order[4]<=0 or order[5]<=0 or order[6]not in (0,1) or order[7]not in (0,1,2,3):
            raise ValueError('invalid order')
    complementary=all(m[6]!=taker[6]for m in makers)
    if any((m[6]!=taker[6])!=(m[3]==taker[3])for m in makers):
        raise ValueError('inconsistent match token')
    taking=[f*m[5]//m[4]for m,f in zip(makers,fills)]
    if any(f<=0 or f>m[4]for m,f in zip(makers,fills)):raise ValueError('invalid fill')
    if complementary:
        tm,tt=sum(taking),sum(fills);path='complementary'
        if tm>ceiling or any(m[3]!=taker[3]for m in makers):raise ValueError('invalid complementary')
    elif taker[6]==0:
        tm=ceiling;tt=sum(f if m[6]==1 else t for m,f,t in zip(makers,fills,taking));path='mint_or_mixed_buy'
    else:
        tm=ceiling;tt=sum(f if m[6]==0 else f-t for m,f,t in zip(makers,fills,taking));path='merge_or_mixed_sell'
    if tm<=0 or tt<=0 or tm>taker[4] or tt<tm*taker[5]//taker[4]:raise ValueError('invalid taker amounts')
    legs=[]
    for role,index,order,making,taking_amount,fee in [
            *[('maker',i,m,f,t,fee)for i,(m,f,t,fee)in enumerate(zip(makers,fills,taking,fees))],
            ('taker',0,taker,tm,tt,tfee)]:
        digest=order_hash(order,exchange,chain)
        side=order[6];principal=making if side==0 else taking_amount;shares=taking_amount if side==0 else making
        if side==1 and fee>principal:raise ValueError('fee exceeds proceeds')
        legs.append(dict(role=role,index=index,order_hash=digest,maker=order[1].lower(),signer=order[2].lower(),
            token=str(order[3]),side=side,making=making,taking=taking_amount,principal=principal,shares=shares,
            fee=fee,signature_type=order[7],signature_status=signature_status(order,digest)if verify_signatures else 'not_checked'))
    return dict(condition='0x'+condition.hex(),path=path,taker_ceiling=ceiling,legs=legs,
                state_validation='not_performed',net_wallet_delta='state_dependent')


def decode_fill(log):
    if log.get('removed'):raise ValueError('removed log')
    if len(log.get('topics',[]))!=4:raise ValueError('invalid topics')
    b=bytes.fromhex(log['data'].removeprefix('0x'))
    if len(b)!=224:raise ValueError('invalid event data')
    side,token,making,taking,fee,_,_=decode(['uint8','uint256','uint256','uint256','uint256','bytes32','bytes32'],b)
    if side not in (0,1):raise ValueError('invalid side')
    return dict(order_hash=log['topics'][1].lower(),maker='0x'+log['topics'][2][-40:].lower(),
        token=str(token),side=side,making=making,taking=taking,fee=fee,
        principal=making if side==0 else taking,shares=taking if side==0 else making)


def fill_identity(leg):
    return tuple(leg[k]for k in ['order_hash','maker','token','side','making','taking','fee'])


def receipt_matches(candidate, fills):
    return Counter(fill_identity(x)for x in candidate['legs'])==Counter(fill_identity(x)for x in fills)


def match_activity(payload, candidate, transaction_hash):
    """Observation bridge only: exact tx/owner/asset/amounts, explicit ambiguity.

    No tolerance guessing and no executable event creation. Unknown aggregation
    or more than 16 eligible legs is not silently treated as a unique match.
    """
    if payload.get('transactionHash','').lower()!=transaction_hash.lower():
        return {'status':'transaction_mismatch'}
    owner=(payload.get('proxyWallet')or(payload.get('trader')or{}).get('address','')).lower()
    if payload.get('conditionId','').lower()!=candidate['condition'].lower():return {'status':'market_mismatch'}
    side={'BUY':0,'SELL':1}.get(payload.get('side'))
    try:
        raw_token=payload.get('asset',payload.get('token_id'))
        if isinstance(raw_token,bool) or not isinstance(raw_token,(str,int)):
            return {'status':'invalid_amount'}
        if isinstance(raw_token,str) and (not raw_token.isascii() or not raw_token.isdecimal()):
            return {'status':'invalid_amount'}
        token=str(int(raw_token))
        if int(token)<0:return {'status':'invalid_amount'}
        quantity=Fraction(Decimal(str(payload['size'])))*1000000
        principal=quantity*Fraction(Decimal(str(payload['price'])))
        if quantity<=0 or principal<=0:
            return {'status':'invalid_amount'}
    except Exception:return {'status':'invalid_amount'}
    indices=[i for i,x in enumerate(candidate['legs'])if x['maker']==owner and x['side']==side and x['token']==token]
    if len(indices)>16:return {'status':'ambiguous'}
    found=[]
    for n in range(1,len(indices)+1):
        for subset in combinations(indices,n):
            if sum(candidate['legs'][i]['shares']for i in subset)==quantity and sum(candidate['legs'][i]['principal']for i in subset)==principal:
                found.append(list(subset))
                if len(found)>1:return {'status':'ambiguous'}
    return {'status':'unique','legs':found[0]}if found else {'status':'unmatched'}


def associate_snapshot(rows, candidate, transaction_hash, receipt_fills):
    """Offline association from ONE source snapshot, retaining multiplicity.

    Caller must first verify successful canonical receipt provenance, including
    the exact chain, exchange and transaction. Exact
    receipt/candidate equality is checked again here. Cash = principal + fee for BUY or principal - fee for SELL
    is an observed row constraint, not a general API or wallet-settlement rule.
    Unique union of disjoint legs is enough to identify a group; row-to-order
    correspondence is not invented. Price conflicts remain explicit. Nothing
    here grants execution authority or changes fixed-share/pricing policy.
    Never concatenate repeated polls, WS connections or topics into `rows`.
    """
    if not receipt_matches(candidate,receipt_fills):return {'status':'receipt_mismatch'}
    if not rows:return {'status':'insufficient_cash_evidence'}
    options=[];price_discrepancies=[];owners=set()
    if len(rows)>16:return {'status':'search_limit'}
    for row_index,p in enumerate(rows):
        if 'usdcSize'not in p:return {'status':'insufficient_cash_evidence'}
        try:
            owner=(p.get('proxyWallet')or(p.get('trader')or{}).get('address','')).lower()
            raw_token=p.get('asset',p.get('token_id'))
            if isinstance(raw_token,bool)or not isinstance(raw_token,(str,int)):raise ValueError()
            if isinstance(raw_token,str)and(not raw_token.isascii()or not raw_token.isdecimal()):raise ValueError()
            token=str(int(raw_token))
            qty=Fraction(Decimal(str(p['size'])))*1000000
            cash=Fraction(Decimal(str(p['usdcSize'])))*1000000
            displayed_principal=qty*Fraction(Decimal(str(p['price'])))
            if int(token)<0 or min(qty,cash,displayed_principal)<=0:raise ValueError()
            if p.get('transactionHash','').lower()!=transaction_hash.lower():raise ValueError()
            if p.get('conditionId','').lower()!=candidate['condition'].lower():raise ValueError()
            side={'BUY':0,'SELL':1}.get(p.get('side'))
            if side is None:return {'status':'unsupported_side'}
        except Exception:return {'status':'invalid_row'}
        owners.add(owner)
        eligible=[i for i,l in enumerate(candidate['legs'])if l['maker']==owner and l['token']==token and l['side']==side]
        if len(eligible)>16:return {'status':'search_limit'}
        masks=[];principals=set()
        for n in range(1,len(eligible)+1):
            for subset in combinations(eligible,n):
                legs=[candidate['legs'][i]for i in subset]
                if sum(l['shares']for l in legs)==qty and sum(l['principal']+(l['fee']if side==0 else -l['fee'])for l in legs)==cash:
                    masks.append(sum(1<<i for i in subset));principals.add(sum(l['principal']for l in legs))
        if not masks:return {'status':'conflict'}
        if principals!={displayed_principal}:price_discrepancies.append(row_index)
        options.append(masks)
    states={0};work=0
    for masks in options:
        next_states=set()
        for used in states:
            for mask in masks:
                work+=1
                if work>200000:return {'status':'search_limit'}
                if not used&mask:next_states.add(used|mask)
        if not next_states:return {'status':'conflict'}
        if len(next_states)>4096:return {'status':'search_limit'}
        states=next_states
    if len(states)!=1:return {'status':'ambiguous'}
    used=next(iter(states))
    legs=[i for i in range(len(candidate['legs']))if used&(1<<i)]
    unallocated=[i for i,l in enumerate(candidate['legs'])if l['maker']in owners and not used&(1<<i)]
    return {'status':'unique_group','transaction_hash':transaction_hash.lower(),
            'legs':legs,'unallocated_legs':unallocated,'row_count':len(rows),
            'price_discrepancy_rows':price_discrepancies,'execution_authority':False,
            'scope':'represented owners only; individual row correspondence not asserted'}
