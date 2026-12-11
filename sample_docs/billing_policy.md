# Billing policy

## Plans
- Starter: $0 per month, 1,000 documents.
- Team: $99 per month, 50,000 documents.
- Enterprise: custom pricing, unlimited documents and a dedicated region.

## Refunds
Monthly charges are refundable within 14 days of the invoice date. Usage
overages are not refundable. Invoices use the prefix `INV-`.

## Duplicate uploads
A document that is uploaded twice is deduplicated by SHA-256 and never billed
twice: the API answers `200 DEDUPLICATED` with `embeddings_skipped=true`.
