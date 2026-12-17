export const validPhone=(value:string)=>/^[2-9][0-9]{8}$/.test(value)
export function pastedPhone(text:string){
  const compact=text.trim().replace(/[ ()-]/g,"")
  const number=compact.replace(/^\+?56(?=[2-9][0-9]{8}$)/,"")
  return validPhone(number)?number:null
}
