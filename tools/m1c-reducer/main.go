// M1C C3 bounded reducer. It reads only a verified C2 sealed package.
package main

import (
 "bytes"
 "crypto/sha256"
 "encoding/binary"
 "encoding/hex"
 "encoding/json"
 "errors"
 "flag"
 "fmt"
 "math"
 "math/big"
 "os"
 "os/exec"
 "path/filepath"
 "sort"
 "strings"
)

const maxBytes = 8_000_000
const maxPackageBytes = 16_000_000
const maxRows = 10_000
const maxGroups = 20_000
const maxDimensions = 8
const maxBits = 4096

type fileEntry struct { Path string `json:"path"`; Bytes int `json:"bytes"`; SHA string `json:"sha256"`; Count int `json:"count"`; Rows int `json:"rows"` }
type snapshotManifest struct {
 Format int `json:"format_version"`
 Status string `json:"status"`
 ID string `json:"snapshot_id"`
 Semantic struct {
  Format int `json:"format_version"`
  TenantScope []string `json:"tenant_scope"`
  Window struct { Start int64 `json:"start_ms"`; End int64 `json:"end_ms"` } `json:"window"`
  Chunks []fileEntry `json:"chunks"`
  Canonical fileEntry `json:"canonical"`
  Conflicts fileEntry `json:"conflicts"`
  PhysicalCount int `json:"physical_attempt_count"`
 } `json:"semantic"`
}
type attempt struct {
 ID string `json:"attempt_row_id"`
 Tenant string `json:"tenant_id"`
 Name string `json:"name"`
 Unit string `json:"unit"`
 Host string `json:"host"`
 Tags map[string]string `json:"tags"`
 Timestamp int64 `json:"event_ts_ms"`
 Value float64 `json:"value"`
}
type canonical struct { ID string `json:"attempt_row_id"`; Tenant string `json:"tenant_id"`; Logical string `json:"logical_key"` }
type dimension struct { Name string; Value *string }
type key struct { Tenant, Name, Unit, Host string; Window uint8; Start int64; Dimensions string }
type aggregate struct { Key key; Tags []dimension; Count uint64; Sum *big.Int; Min, Max float64 }
type outputRow struct {
 Tenant string `json:"tenant_id"`
 Name string `json:"name"`
 Unit string `json:"unit"`
 Host string `json:"host"`
 Tags [][]any `json:"tag_dimensions"`
 Window string `json:"window"`
 Start int64 `json:"start_ms"`
 Count uint64 `json:"count"`
 SumBits string `json:"sum_bits"`
 MinBits string `json:"min_bits"`
 MaxBits string `json:"max_bits"`
 AverageBits string `json:"average_bits"`
}
type result struct { Rows []outputRow `json:"rows"`; SemanticSHA string `json:"semantic_sha256"` }

func digest(data []byte) string { h:=sha256.Sum256(data); return hex.EncodeToString(h[:]) }
func putU32(b *bytes.Buffer, n uint32) { var x [4]byte; binary.BigEndian.PutUint32(x[:],n); b.Write(x[:]) }
func putU64(b *bytes.Buffer, n uint64) { var x [8]byte; binary.BigEndian.PutUint64(x[:],n); b.Write(x[:]) }
func putText(b *bytes.Buffer, s string) error { if uint64(len(s))>uint64(^uint32(0)) { return errors.New("oversized string") }; putU32(b,uint32(len(s))); b.WriteString(s); return nil }
func bits(v float64) string { if v==0 { v=0 }; return fmt.Sprintf("%016x",math.Float64bits(v)) }
func rounded(n *big.Int, count uint64) (float64,error) {
 if count==0 { return 0, errors.New("zero count") }
 denominator:=new(big.Int).Lsh(big.NewInt(1),1074)
 denominator.Mul(denominator,new(big.Int).SetUint64(count))
 value,_:=new(big.Rat).SetFrac(n,denominator).Float64()
 if math.IsInf(value,0)||math.IsNaN(value) { return 0,errors.New("binary64 overflow") }
 if value==0 { value=0 }
 return value,nil
}
func scaled(v float64) (*big.Int,error) {
 if math.IsNaN(v)||math.IsInf(v,0) { return nil,errors.New("nonfinite input") }
 b:=math.Float64bits(v); exponent:=(b>>52)&0x7ff; fraction:=b&((uint64(1)<<52)-1)
 coefficient:=new(big.Int)
 if exponent==0 { coefficient.SetUint64(fraction) } else { coefficient.SetUint64(fraction|(uint64(1)<<52)); coefficient.Lsh(coefficient,uint(exponent-1)) }
 if b>>63!=0 { coefficient.Neg(coefficient) }
 return coefficient,nil
}
func floorWindow(ms, width int64) (int64,error) { q:=ms/width; if ms%width<0 { q-- }; if q<(-1<<63)/width { return 0,errors.New("window start overflow") }; return q*width,nil }
func readBounded(path string, entry fileEntry, expectedPath string) ([]byte,error) {
 if entry.Path!=expectedPath || entry.Bytes<0 || entry.Bytes>maxBytes { return nil,errors.New("invalid package file inventory") }
 full:=filepath.Join(path,entry.Path)
 info,err:=os.Lstat(full); if err!=nil { return nil,err }; if !info.Mode().IsRegular() { return nil,errors.New("linked or nonregular package file") }
 data,err:=os.ReadFile(full); if err!=nil { return nil,err }
 if len(data)!=entry.Bytes || digest(data)!=entry.SHA { return nil,errors.New("package file hash or length mismatch") }
 return data,nil
}
func verifyPython(verifier, snapshot string) error {
 cmd:=exec.Command("python3",verifier,"verify","--output",snapshot)
 output,err:=cmd.CombinedOutput(); if err!=nil { return fmt.Errorf("C2 package verification failed: %s",strings.TrimSpace(string(output))) }; return nil
}
func copySnapshot(source, output, verifier string) (string,string,error) {
 if err:=verifyPython(verifier,source);err!=nil { return "","",err }
 name:=filepath.Base(source); if !strings.HasPrefix(name,"snapshot-") { return "","",errors.New("input is not a sealed snapshot path") }
 temporary,err:=os.MkdirTemp(output,".input-");if err!=nil{return "","",err}
 destination:=filepath.Join(temporary,name)
 if err=os.Mkdir(destination,0700);err!=nil{os.RemoveAll(temporary);return "","",err}
 bytesCopied:=0; files:=0
 err=filepath.WalkDir(source,func(path string,entry os.DirEntry,walkErr error)error{
  if walkErr!=nil{return walkErr}; relative,e:=filepath.Rel(source,path);if e!=nil{return e};if relative=="."{return nil}
  target:=filepath.Join(destination,relative)
  if entry.IsDir(){return os.Mkdir(target,0700)}
  info,e:=entry.Info();if e!=nil{return e};if !info.Mode().IsRegular(){return errors.New("nonregular snapshot input")}
  if info.Size()>maxPackageBytes{return errors.New("snapshot file limit exceeded")}
  files++;bytesCopied+=int(info.Size());if files>64||bytesCopied>maxPackageBytes{return errors.New("snapshot copy limit exceeded")}
  data,e:=os.ReadFile(path);if e!=nil{return e};if len(data)!=int(info.Size()){return errors.New("snapshot changed during copy")}
  return saveFile(target,data)
 });if err!=nil{os.RemoveAll(temporary);return "","",err}
 return destination,temporary,nil
}
func load(snapshot, verifier string) (snapshotManifest,map[string]attempt,[]canonical,error) {
 var manifest snapshotManifest
 if err:=verifyPython(verifier,snapshot); err!=nil { return manifest,nil,nil,err }
 raw,err:=os.ReadFile(filepath.Join(snapshot,"manifest.json")); if err!=nil { return manifest,nil,nil,err }
 if len(raw)>100_000 { return manifest,nil,nil,errors.New("oversized manifest") }
 if err=json.Unmarshal(raw,&manifest); err!=nil { return manifest,nil,nil,err }
 if manifest.Format!=1||manifest.Semantic.Format!=1||manifest.Status!="sealed"||manifest.ID==""||manifest.Semantic.PhysicalCount>maxRows { return manifest,nil,nil,errors.New("unsupported C2 snapshot") }
 rows:=make(map[string]attempt)
 total:=0
 for i,entry:=range manifest.Semantic.Chunks {
  data,e:=readBounded(snapshot,entry,fmt.Sprintf("chunks/%04d.jsonl",i)); if e!=nil { return manifest,nil,nil,e }
  if !bytes.HasSuffix(data,[]byte("\n")) { return manifest,nil,nil,errors.New("truncated chunk") }
  lines:=bytes.Split(data[:len(data)-1],[]byte("\n")); if len(lines)!=entry.Rows { return manifest,nil,nil,errors.New("chunk row count mismatch") }
  for _,line:=range lines { var row attempt; if e=json.Unmarshal(line,&row); e!=nil { return manifest,nil,nil,e }; if row.ID=="" { return manifest,nil,nil,errors.New("missing physical ID") }; if _,exists:=rows[row.ID]; exists { return manifest,nil,nil,errors.New("duplicate physical ID") }; rows[row.ID]=row; total++; if total>maxRows { return manifest,nil,nil,errors.New("row limit exceeded") } }
 }
 if total!=manifest.Semantic.PhysicalCount { return manifest,nil,nil,errors.New("physical row count mismatch") }
 data,err:=readBounded(snapshot,manifest.Semantic.Canonical,"canonical.json"); if err!=nil { return manifest,nil,nil,err }
 var selected []canonical; if err=json.Unmarshal(data,&selected); err!=nil { return manifest,nil,nil,err }
 if len(selected)!=manifest.Semantic.Canonical.Count { return manifest,nil,nil,errors.New("canonical count mismatch") }
 if len(selected)>maxRows { return manifest,nil,nil,errors.New("canonical limit exceeded") }
 seen:=make(map[string]bool)
 for _,item:=range selected { row,ok:=rows[item.ID]; if !ok||row.Tenant!=item.Tenant||seen[item.ID] { return manifest,nil,nil,errors.New("corrupt canonical membership") }; seen[item.ID]=true }
 if err=verifyPython(verifier,snapshot); err!=nil { return manifest,nil,nil,err }
 return manifest,rows,selected,nil
}
func groupLess(a,b *aggregate) bool {
 for i,x:=range []string{a.Key.Tenant,a.Key.Name,a.Key.Unit,a.Key.Host} { y:=[]string{b.Key.Tenant,b.Key.Name,b.Key.Unit,b.Key.Host}[i]; if x!=y { return x<y } }
 for i,x:=range a.Tags { y:=b.Tags[i]; if x.Name!=y.Name { return x.Name<y.Name }; if x.Value==nil&&y.Value!=nil { return true }; if x.Value!=nil&&y.Value==nil { return false }; if x.Value!=nil&&*x.Value!=*y.Value { return *x.Value<*y.Value } }
 if a.Key.Window!=b.Key.Window { return a.Key.Window<b.Key.Window }; return a.Key.Start<b.Key.Start
}
func encodeKey(b *bytes.Buffer,row outputRow) error {
 for _,s:=range []string{row.Tenant,row.Name,row.Unit,row.Host} { if err:=putText(b,s); err!=nil { return err } }
 putU32(b,uint32(len(row.Tags)))
 for _,pair:=range row.Tags { name:=pair[0].(string); if err:=putText(b,name); err!=nil { return err }; if pair[1]==nil { b.WriteByte(0) } else { b.WriteByte(1); if err:=putText(b,pair[1].(string)); err!=nil { return err } } }
 if row.Window=="hour" { b.WriteByte(1) } else { b.WriteByte(2) }
 putU64(b,uint64(row.Start)); return nil
}
func reduce(manifest snapshotManifest, rows map[string]attempt, selected []canonical, dimensions []string) (result,error) {
 var result result
 if len(dimensions)>maxDimensions { return result,errors.New("dimension limit exceeded") }
 sort.Strings(dimensions); for i,d:=range dimensions { if d==""||i>0&&dimensions[i-1]==d { return result,errors.New("duplicate or empty dimension") } }
 groups:=make(map[key]*aggregate)
 for _,member:=range selected {
  row:=rows[member.ID]
  if row.Timestamp<manifest.Semantic.Window.Start||row.Timestamp>=manifest.Semantic.Window.End { continue }
  if math.IsNaN(row.Value)||math.IsInf(row.Value,0) { return result,errors.New("nonfinite value") }
  dim:=make([]dimension,0,len(dimensions)); dimbuf:=new(bytes.Buffer)
  for _,name:=range dimensions { value,found:=row.Tags[name]; if err:=putText(dimbuf,name); err!=nil { return result,err }; if found { copy:=value; dim=append(dim,dimension{name,&copy}); dimbuf.WriteByte(1); if err:=putText(dimbuf,value); err!=nil { return result,err } } else { dim=append(dim,dimension{name,nil}); dimbuf.WriteByte(0) } }
  amount,err:=scaled(row.Value); if err!=nil { return result,err }
  for _,kind:=range []uint8{1,2} {
   width:=int64(3_600_000); if kind==2 { width=86_400_000 }
   start,e:=floorWindow(row.Timestamp,width); if e!=nil { return result,e }
   groupKey:=key{row.Tenant,row.Name,row.Unit,row.Host,kind,start,dimbuf.String()}
   agg:=groups[groupKey]; if agg==nil { if len(groups)>=maxGroups { return result,errors.New("group limit exceeded") }; agg=&aggregate{Key:groupKey,Tags:dim,Sum:new(big.Int)}; groups[groupKey]=agg; agg.Min=row.Value; agg.Max=row.Value }
   if agg.Count==^uint64(0) { return result,errors.New("count overflow") }; agg.Count++
   agg.Sum.Add(agg.Sum,amount); if agg.Sum.BitLen()>maxBits { return result,errors.New("accumulator limit exceeded") }
   if row.Value<agg.Min { agg.Min=row.Value }; if row.Value>agg.Max { agg.Max=row.Value }
  }
 }
 ordered:=make([]*aggregate,0,len(groups)); for _,agg:=range groups { ordered=append(ordered,agg) }; sort.Slice(ordered,func(i,j int)bool{return groupLess(ordered[i],ordered[j])})
 result.Rows=make([]outputRow,0,len(ordered)); payload:=new(bytes.Buffer); payload.WriteString("m1c.rollup.v1\x00"); putU64(payload,uint64(len(ordered)))
 for _,agg:=range ordered {
  sum,err:=rounded(agg.Sum,1); if err!=nil { return result,err }; average,err:=rounded(agg.Sum,agg.Count); if err!=nil { return result,err }
  tags:=make([][]any,0,len(agg.Tags)); for _,d:=range agg.Tags { if d.Value==nil { tags=append(tags,[]any{d.Name,nil}) } else { tags=append(tags,[]any{d.Name,*d.Value}) } }
  window:="hour"; if agg.Key.Window==2 { window="day" }
  row:=outputRow{agg.Key.Tenant,agg.Key.Name,agg.Key.Unit,agg.Key.Host,tags,window,agg.Key.Start,agg.Count,bits(sum),bits(agg.Min),bits(agg.Max),bits(average)}
  if err=encodeKey(payload,row); err!=nil { return result,err }; putU64(payload,row.Count)
  for _,v:=range []float64{sum,agg.Min,agg.Max,average} { if v==0 { v=0 }; putU64(payload,math.Float64bits(v)) }
  result.Rows=append(result.Rows,row)
 }
 result.SemanticSHA=digest(payload.Bytes()); return result,nil
}
func saveFile(path string,data []byte) error { file,err:=os.OpenFile(path,os.O_WRONLY|os.O_CREATE|os.O_EXCL,0600); if err!=nil{return err}; defer file.Close(); if _,err=file.Write(data);err!=nil{return err}; return file.Sync() }
func syncDir(path string) error { dir,err:=os.Open(path);if err!=nil{return err};defer dir.Close();return dir.Sync() }
func run() error {
 var snapshot,output,verifier,revision string; var dimensions multiFlag
 flag.StringVar(&snapshot,"snapshot","","sealed C2 package directory"); flag.StringVar(&output,"output","","private output root"); flag.StringVar(&verifier,"verifier","scripts/m1c_snapshot_export.py","C2 verifier")
 flag.StringVar(&revision,"code-revision","","exact source revision"); flag.Var(&dimensions,"dimension-tag","optional tag dimension, repeatable"); flag.Parse()
 if snapshot==""||output==""||revision=="" { return errors.New("snapshot, output and code-revision required") }
 info,err:=os.Lstat(output); if err!=nil { if !os.IsNotExist(err) { return err }; if err=os.Mkdir(output,0700);err!=nil{return err}; info,err=os.Lstat(output);if err!=nil{return err} }
 if !info.IsDir()||info.Mode().Perm()&0077!=0 { return errors.New("output root must be private") }
 copied,temporary,err:=copySnapshot(snapshot,output,verifier);if err!=nil{return err};defer os.RemoveAll(temporary)
 manifest,attempts,selected,err:=load(copied,verifier); if err!=nil{return err}
 reduced,err:=reduce(manifest,attempts,selected,dimensions); if err!=nil{return err}
 content,err:=json.Marshal(reduced); if err!=nil{return err}; content=append(content,'\n'); if len(content)>maxBytes { return errors.New("output byte limit exceeded") }
 if dimensions==nil { dimensions=[]string{} }
 identity:=struct { Format int `json:"format_version"`; Snapshot string `json:"snapshot_id"`; Contract int `json:"aggregation_contract_version"`; Code string `json:"code_revision"`; Dimensions []string `json:"dimension_tags"` }{1,manifest.ID,1,revision,dimensions}
 identityBytes,err:=json.Marshal(identity);if err!=nil{return err}; rebuild:=digest(append([]byte("m1c.rebuild.v1\x00"),identityBytes...))
 semantic:=struct { Format int `json:"format_version"`; Snapshot string `json:"snapshot_id"`; Contract int `json:"aggregation_contract_version"`; Code string `json:"code_revision"`; Dimensions []string `json:"dimension_tags"`; Rows int `json:"row_count"`; OutputSHA string `json:"output_sha256"`; SemanticSHA string `json:"semantic_sha256"` }{1,manifest.ID,1,revision,dimensions,len(reduced.Rows),digest(content),reduced.SemanticSHA}
 packageManifest,err:=json.Marshal(struct { Format int `json:"format_version"`; Status string `json:"status"`; Rebuild string `json:"rebuild_id"`; Semantic any `json:"semantic"` }{1,"sealed",rebuild,semantic}); if err!=nil{return err}; packageManifest=append(packageManifest,'\n')
 stage,err:=os.MkdirTemp(output,".stage-");if err!=nil{return err}; successful:=false;defer func(){if !successful { os.WriteFile(filepath.Join(stage,"failure.json"),[]byte("{\"status\":\"failed\"}\n"),0600); os.Rename(stage,filepath.Join(output,".failed-"+filepath.Base(stage)[7:])) }}()
 if err=saveFile(filepath.Join(stage,"rows.json"),content);err!=nil{return err};if err=saveFile(filepath.Join(stage,"manifest.json"),packageManifest);err!=nil{return err}
 if err=syncDir(stage);err!=nil{return err}; if err=verifyPython(verifier,copied);err!=nil{return err}
 if os.Getenv("M1C_REDUCER_FAIL_BEFORE_SEAL")=="1" { return errors.New("injected pre-seal interruption") }
 target:=filepath.Join(output,"rebuild-"+rebuild)
 if _,err=os.Stat(target);err==nil { prior,e:=os.ReadFile(filepath.Join(target,"manifest.json"));if e!=nil||!bytes.Equal(prior,packageManifest){return errors.New("existing rebuild ID differs")}; priorRows,e:=os.ReadFile(filepath.Join(target,"rows.json"));if e!=nil||!bytes.Equal(priorRows,content){return errors.New("existing rebuild rows differ")}; os.RemoveAll(stage);successful=true;fmt.Println(target);return nil } else if !os.IsNotExist(err){return err}
 if err=os.Rename(stage,target);err!=nil{return err}; if err=syncDir(output);err!=nil{os.RemoveAll(target);return err};successful=true;fmt.Println(target);return nil
}
type multiFlag []string
func (m *multiFlag) String() string { return strings.Join(*m,",") }
func (m *multiFlag) Set(v string) error { *m=append(*m,v); return nil }
func main(){if err:=run();err!=nil{fmt.Fprintln(os.Stderr,"M1C_REDUCER_REJECTED:",err);os.Exit(2)}}

