import type {ReactNode} from "react"
import {stockStatus,units} from "@/lib/sales-field"

const symbols={available:"M3 8l3 3 7-7",loose:"M8 2.5 15 14H1z M8 6.5v3m0 2.25v.1",
  empty:"M4 4l8 8m0-8-8 8",unknown:"M8 4v4l2 1.5 M14.5 8a6.5 6.5 0 1 1-13 0 6.5 6.5 0 1 1 13 0",
  full:"M1 8l3 3 6-7m-3 6 2 2 6-7"}

type Props={stock:number|null;box?:number|null;count?:number;children?:ReactNode}
export function StockBadge({stock,box,count=0,children}:Props){
  const {tone,label}=stockStatus(stock,box,count)
  return <small className="stock-detail">
    <span className={"stock-badge stock-"+tone}>
      <svg aria-hidden="true" width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor"
        strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round"><path d={symbols[tone]}/></svg>
      <span>{label}</span>
    </span>
    {count>0&&stock!=null&&stock>0&&<span>BC · {units(stock,box)}</span>}
    {children}
  </small>
}
