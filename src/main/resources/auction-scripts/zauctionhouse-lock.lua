local lockKey = KEYS[1]
local itemKey = KEYS[2]
local tokenValue = ARGV[1]
local ttlMs = tonumber(ARGV[2])
local listedScope = ARGV[3]

local currentState = redis.call('HGET', itemKey, 'state')

-- DELETED est terminal pour TOUS les usages : l'annonce n'existe plus nulle part.
if currentState == 'DELETED' then
    return -1
end

-- SOLD et REMOVED sont terminaux pour le SEUL cycle de vente : l'annonce est sortie
-- de la vente, mais l'acheteur (bucket PURCHASED) ou le vendeur (bucket EXPIRED)
-- doit encore pouvoir la reclamer, ce qui passe par un verrou hors portee LISTED.
if listedScope == '1' and (currentState == 'SOLD' or currentState == 'REMOVED') then
    return -1
end

-- Un etat LOCKED ne bloque que tant que la cle de verrou existe : si elle a expire,
-- le detenteur precedent a disparu sans deverrouiller.
if currentState == 'LOCKED' and redis.call('EXISTS', lockKey) == 1 then
    return 0
end

local acquired = redis.call('SET', lockKey, tokenValue, 'NX', 'PX', ttlMs)
if not acquired then
    return 0
end

-- On memorise l'etat precedent pour pouvoir le RESTAURER au deverrouillage.
-- Sans lui, verrouiller un item SOLD pour une reclamation puis le deverrouiller
-- le repasserait a AVAILABLE : un item vendu redeviendrait achetable.
local previous = currentState
if previous == false or previous == 'LOCKED' then previous = 'AVAILABLE' end
redis.call('HSET', itemKey, 'prev', previous)

redis.call('HSET', itemKey, 'state', 'LOCKED')
redis.call('HSET', itemKey, 'lock', tokenValue)
return 1
