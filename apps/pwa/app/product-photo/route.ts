import sharp from "sharp"

// Public thumbnails only. Never forward credentials, arbitrary hosts or redirects.
export async function GET(request: Request) {
  const code = new URL(request.url).searchParams.get("code") || ""
  if (!/^[a-zA-Z0-9_-]{1,80}$/.test(code)) return new Response(null,{status:400})
  try {
    const source = await fetch("https://cat.quillotana.cl/products/"+code+".webp", {
      redirect:"error", credentials:"omit", signal:AbortSignal.timeout(12000), cache:"no-store"
    })
    if (!source.ok) return new Response(null,{status:source.status===404||source.status===410?404:source.status===429?429:502})
    if (!source.body) return new Response(null,{status:502})
    const reader = source.body.getReader()
    const chunks: Uint8Array[] = []
    let size = 0
    while(true){
      const {done,value}=await reader.read()
      if(done)break
      size+=value.length
      if(size>6000000){await reader.cancel();return new Response(null,{status:413})}
      chunks.push(value)
    }
    const input=Buffer.concat(chunks)
    if(input.toString("ascii",0,4)!=="RIFF"||input.toString("ascii",8,12)!=="WEBP")
      return new Response(null,{status:415})
    const photo=await sharp(input,{limitInputPixels:25000000})
      .resize(360,360,{fit:"inside",withoutEnlargement:true}).webp({quality:78}).toBuffer()
    return new Response(new Uint8Array(photo),{headers:{
      "Content-Type":"image/webp","Cache-Control":"public, max-age=86400","X-Content-Type-Options":"nosniff"
    }})
  }catch{return new Response(null,{status:502})}
}
