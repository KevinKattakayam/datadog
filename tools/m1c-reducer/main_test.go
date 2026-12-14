package main

import (
 "math"
 "math/big"
 "testing"
)

func TestExactCancellation(t *testing.T) {
 a,_:=scaled(1e300);b,_:=scaled(-1e300);c,_:=scaled(0.1)
 sum:=new(big.Int).Add(a,b);sum.Add(sum,c)
 got,err:=rounded(sum,1);if err!=nil||math.Float64bits(got)!=math.Float64bits(0.1){t.Fatalf("exact cancellation: %v %v",got,err)}
}
func TestHalfwayEven(t *testing.T) {
 a,_:=scaled(1);b,_:=scaled(1+math.Ldexp(1,-52))
 got,err:=rounded(new(big.Int).Add(a,b),2)
 if err!=nil||got!=1{t.Fatalf("halfway ties-to-even: %v %v",got,err)}
}
func TestSubnormalAndSignedZero(t *testing.T) {
 min:=math.SmallestNonzeroFloat64
 a,_:=scaled(min);b,_:=scaled(-min)
 got,err:=rounded(a,1);if err!=nil||math.Float64bits(got)!=math.Float64bits(min){t.Fatalf("subnormal: %v %v",got,err)}
 got,err=rounded(b,2);if err!=nil||math.Float64bits(got)!=0{t.Fatalf("negative halfway to zero: %v %v",got,err)}
}
func TestOverflowAndWindow(t *testing.T) {
 a,_:=scaled(math.MaxFloat64);a.Mul(a,big.NewInt(2))
 if _,err:=rounded(a,1);err==nil{t.Fatal("overflow accepted")}
 start,err:=floorWindow(-1,3_600_000);if err!=nil||start!=-3_600_000{t.Fatalf("negative UTC hour: %d %v",start,err)}
 if _,err=floorWindow(-1<<63,3_600_000);err==nil{t.Fatal("out-of-range window accepted")}
}
