import type {SalesOpportunities} from "./api"

// The route snapshot and the opportunity snapshot can finish at different
// times. A client id on its own is never sufficient to reuse a snapshot.
export function validOpportunities(data:SalesOpportunities|null|undefined,seller:string,date:string):data is SalesOpportunities{
  if(!data||!seller||data.seller!==seller||data.date!==date||!Array.isArray(data.items))return false
  const cutoff=Date.parse(date+"T12:00:00Z")-86400000
  return Number.isFinite(cutoff)&&data.through===new Date(cutoff).toISOString().slice(0,10)&&
    typeof data.complete==="boolean"&&typeof data.products_complete==="boolean"&&typeof data.orders_complete==="boolean"&&
    data.items.every(row=>row?.seller===seller&&Number.isSafeInteger(row.id)&&row.id>0&&Array.isArray(row.products))
}
