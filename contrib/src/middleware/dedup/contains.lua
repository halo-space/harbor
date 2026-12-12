-- BF.EXISTS returns 0 for both missing keys and keys of the wrong type.
if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('BF.INFO', KEYS[1], 'CAPACITY')
end
return redis.call('BF.EXISTS', KEYS[1], ARGV[1])
