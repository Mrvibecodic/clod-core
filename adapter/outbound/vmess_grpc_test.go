package outbound

import "testing"

func TestVmessGrpcMTU(t *testing.T) {
	v, err := NewVmess(VmessOption{
		Name: "test", Server: "127.0.0.1", Port: 1, Cipher: "auto", Network: "grpc",
		UUID: "11111111-1111-4111-8111-111111111111",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	conn, err := v.gunClient.Dial()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got := conn.(interface{ WriterMTU() int }).WriterMTU(); got != vmessWriterMTU {
		t.Fatalf("got %d", got)
	}
}
