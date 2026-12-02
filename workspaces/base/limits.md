# Limits

- A message queued under a subscription identifier that no longer names a matching subscriber (a filter changed by a deploy, a hash collision) goes to every subscriber whose filter matches, and a server that queued a copy per subscription may deliver it twice to one, so handlers must be idempotent (mqtt-t239, mqtt-t240).
