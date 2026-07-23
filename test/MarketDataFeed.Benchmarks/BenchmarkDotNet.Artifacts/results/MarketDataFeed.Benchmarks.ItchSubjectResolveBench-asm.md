## .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3 (Job: DefaultJob)

```assembly
; MarketDataFeed.Benchmarks.ItchSubjectResolveBench.Switch_Batch1000()
       push      rdi
       push      rsi
       push      rbx
       sub       rsp,20
       mov       rbx,rcx
       xor       esi,esi
       xor       edi,edi
       jmp       short M00_L02
M00_L00:
       inc       esi
M00_L01:
       inc       edi
       cmp       edi,3E8
       jge       short M00_L03
M00_L02:
       mov       rcx,[rbx+10]
       cmp       edi,[rcx+8]
       jae       short M00_L04
       movzx     ecx,byte ptr [rcx+rdi+10]
       call      qword ptr [7FFA074A4690]; MarketDataFeed.Benchmarks.ItchSubjectResolveBench.ResolveSwitch(Byte)
       test      rax,rax
       je        short M00_L01
       jmp       short M00_L00
M00_L03:
       mov       eax,esi
       add       rsp,20
       pop       rbx
       pop       rsi
       pop       rdi
       ret
M00_L04:
       call      CORINFO_HELP_RNGCHKFAIL
       int       3
; Total bytes of code 71
```
```assembly
; MarketDataFeed.Benchmarks.ItchSubjectResolveBench.ResolveSwitch(Byte)
M01_L00:
       movzx     eax,cl
       add       eax,0FFFFFFB9
       cmp       eax,26
       ja        short M01_L01
       mov       eax,eax
       lea       rcx,[7FFA071BA3F8]
       mov       ecx,[rcx+rax*4]
       lea       rdx,[M01_L00]
       add       rcx,rdx
       jmp       rcx
M01_L01:
       xor       eax,eax
M01_L02:
       ret
       mov       rax,1BF24D164B8
       jmp       short M01_L02
       mov       rax,1BF24D16368
       jmp       short M01_L02
       mov       rax,1BF24D16330
       jmp       short M01_L02
       mov       rax,1BF24D163A0
       jmp       short M01_L02
       mov       rax,1BF24D163D8
       jmp       short M01_L02
       mov       rax,1BF24D16410
       jmp       short M01_L02
       mov       rax,1BF24D16448
       jmp       short M01_L02
       mov       rax,1BF24D16480
       jmp       short M01_L02
       mov       rax,1BF24D164F0
       jmp       short M01_L02
       mov       rax,1BF24D16528
       jmp       short M01_L02
       mov       rax,1BF24D16560
       jmp       near ptr M01_L02
       mov       rax,1BF24D16598
       jmp       near ptr M01_L02
       mov       rax,1BF24D165D0
       jmp       near ptr M01_L02
       mov       rax,1BF24D16608
       jmp       near ptr M01_L02
       mov       rax,1BF24D16640
       jmp       near ptr M01_L02
       mov       rax,1BF24D16678
       jmp       near ptr M01_L02
       mov       rax,1BF24D166B0
       jmp       near ptr M01_L02
       mov       rax,1BF24D166E8
       jmp       near ptr M01_L02
       mov       rax,1BF24D16720
       jmp       near ptr M01_L02
       mov       rax,1BF24D16758
       jmp       near ptr M01_L02
; Total bytes of code 308
```

## .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3 (Job: DefaultJob)

```assembly
; MarketDataFeed.Benchmarks.ItchSubjectResolveBench.Array_Batch1000()
       push      rdi
       push      rsi
       push      rbp
       push      rbx
       sub       rsp,28
       mov       rbx,rcx
       xor       esi,esi
       mov       rdi,[rbx+8]
       xor       ebp,ebp
       jmp       short M00_L03
M00_L00:
       mov       eax,esi
       add       rsp,28
       pop       rbx
       pop       rbp
       pop       rsi
       pop       rdi
       ret
M00_L01:
       inc       esi
M00_L02:
       inc       ebp
       cmp       ebp,3E8
       jge       short M00_L00
M00_L03:
       mov       rdx,[rbx+10]
       cmp       ebp,[rdx+8]
       jae       short M00_L04
       movzx     edx,byte ptr [rdx+rbp+10]
       mov       rcx,rdi
       call      qword ptr [7FFA0747FBD0]; MarketDataFeed.Benchmarks.ItchSubjectResolveBench.ResolveArray(System.String[], Byte)
       test      rax,rax
       je        short M00_L02
       jmp       short M00_L01
M00_L04:
       call      CORINFO_HELP_RNGCHKFAIL
       int       3
; Total bytes of code 80
```
```assembly
; MarketDataFeed.Benchmarks.ItchSubjectResolveBench.ResolveArray(System.String[], Byte)
       sub       rsp,28
       movzx     eax,dl
       cmp       eax,[rcx+8]
       jae       short M01_L00
       mov       rax,[rcx+rax*8+10]
       add       rsp,28
       ret
M01_L00:
       call      CORINFO_HELP_RNGCHKFAIL
       int       3
; Total bytes of code 28
```

