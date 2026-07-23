## .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3 (Job: ShortRun(IterationCount=3, LaunchCount=1, WarmupCount=3))

```assembly
; MarketDataFeed.Benchmarks.JitDevirtualizeBench.InterfaceField()
;     public int InterfaceField() => _iface.Call(N);
;                                    ^^^^^^^^^^^^^^
       mov       rcx,[rcx+8]
       mov       edx,989680
       cmp       [rcx],ecx
       jmp       qword ptr [7FFA0749FD38]; MarketDataFeed.Benchmarks.JitDevirtualizeBench+ViaInterface.Call(Int32)
; Total bytes of code 17
```
```assembly
; MarketDataFeed.Benchmarks.JitDevirtualizeBench+ViaInterface.Call(Int32)
;         public int Call(int n) => HotLoop(_svc, n);
;                                   ^^^^^^^^^^^^^^^^
       sub       rsp,28
       mov       r8d,edx
       mov       rdx,[rcx+8]
       mov       rcx,7FFA074F7AB8
       call      qword ptr [7FFA0749FD50]; MarketDataFeed.Benchmarks.JitDevirtualizeBench.HotLoop[[System.__Canon, System.Private.CoreLib]](System.__Canon, Int32)
       nop
       add       rsp,28
       ret
; Total bytes of code 33
```
```assembly
; MarketDataFeed.Benchmarks.JitDevirtualizeBench.HotLoop[[System.__Canon, System.Private.CoreLib]](System.__Canon, Int32)
;         int sum = 0;
;         ^^^^^^^^^^^^
;         for (int i = 0; i < n; i++)
;              ^^^^^^^^^
;             sum += svc.Process(i);
;             ^^^^^^^^^^^^^^^^^^^^^^
;         return sum;
;         ^^^^^^^^^^^
       push      r15
       push      r14
       push      rdi
       push      rsi
       push      rbp
       push      rbx
       sub       rsp,28
       mov       rsi,rdx
       mov       ebx,r8d
       xor       edi,edi
       xor       ebp,ebp
       test      ebx,ebx
       jle       short M02_L01
       test      rsi,rsi
       je        short M02_L02
       mov       r14,[rsi]
       mov       r15,offset MT_MarketDataFeed.Benchmarks.JitDevirtualizeBench+ServiceImpl
       cmp       r14,r15
       jne       short M02_L02
       mov       ecx,1
       nop       word ptr [rax+rax]
M02_L00:
       mov       edx,ecx
       add       edi,edx
       add       ecx,2
       dec       ebx
       jne       short M02_L00
M02_L01:
       mov       eax,edi
       add       rsp,28
       pop       rbx
       pop       rbp
       pop       rsi
       pop       rdi
       pop       r14
       pop       r15
       ret
M02_L02:
       mov       r14,[rsi]
       mov       r15,offset MT_MarketDataFeed.Benchmarks.JitDevirtualizeBench+ServiceImpl
M02_L03:
       cmp       r14,r15
       jne       short M02_L05
       lea       edx,[rbp*2+1]
M02_L04:
       add       edi,edx
       inc       ebp
       cmp       ebp,ebx
       jl        short M02_L03
       jmp       short M02_L01
M02_L05:
       mov       rcx,rsi
       mov       edx,ebp
       mov       r11,7FFA070804E0
       call      qword ptr [r11]
       mov       edx,eax
       jmp       short M02_L04
; Total bytes of code 147
```

## .NET 10.0.9 (10.0.9, 10.0.926.27113), X64 RyuJIT x86-64-v3 (Job: ShortRun(IterationCount=3, LaunchCount=1, WarmupCount=3))

```assembly
; MarketDataFeed.Benchmarks.JitDevirtualizeBench.ConcreteField()
;     public int ConcreteField() => _concrete.Call(N);
;                                   ^^^^^^^^^^^^^^^^^
       mov       rcx,[rcx+10]
       mov       edx,989680
       cmp       [rcx],ecx
       jmp       qword ptr [7FFA0747FD38]; MarketDataFeed.Benchmarks.JitDevirtualizeBench+ViaConcrete.Call(Int32)
; Total bytes of code 17
```
```assembly
; MarketDataFeed.Benchmarks.JitDevirtualizeBench+ViaConcrete.Call(Int32)
;         public int Call(int n) => HotLoop(_svc, n);
;                                   ^^^^^^^^^^^^^^^^
       sub       rsp,28
       mov       r8d,edx
       mov       rdx,[rcx+8]
       mov       rcx,7FFA074D7AB8
       call      qword ptr [7FFA0747FD50]; MarketDataFeed.Benchmarks.JitDevirtualizeBench.HotLoop[[System.__Canon, System.Private.CoreLib]](System.__Canon, Int32)
       nop
       add       rsp,28
       ret
; Total bytes of code 33
```
```assembly
; MarketDataFeed.Benchmarks.JitDevirtualizeBench.HotLoop[[System.__Canon, System.Private.CoreLib]](System.__Canon, Int32)
;         int sum = 0;
;         ^^^^^^^^^^^^
;         for (int i = 0; i < n; i++)
;              ^^^^^^^^^
;             sum += svc.Process(i);
;             ^^^^^^^^^^^^^^^^^^^^^^
;         return sum;
;         ^^^^^^^^^^^
       push      r15
       push      r14
       push      rdi
       push      rsi
       push      rbp
       push      rbx
       sub       rsp,28
       mov       rsi,rdx
       mov       ebx,r8d
       xor       edi,edi
       xor       ebp,ebp
       test      ebx,ebx
       jle       short M02_L01
       test      rsi,rsi
       je        short M02_L02
       mov       r14,[rsi]
       mov       r15,offset MT_MarketDataFeed.Benchmarks.JitDevirtualizeBench+ServiceImpl
       cmp       r14,r15
       jne       short M02_L02
       mov       ecx,1
       nop       word ptr [rax+rax]
M02_L00:
       mov       edx,ecx
       add       edi,edx
       add       ecx,2
       dec       ebx
       jne       short M02_L00
M02_L01:
       mov       eax,edi
       add       rsp,28
       pop       rbx
       pop       rbp
       pop       rsi
       pop       rdi
       pop       r14
       pop       r15
       ret
M02_L02:
       mov       r14,[rsi]
       mov       r15,offset MT_MarketDataFeed.Benchmarks.JitDevirtualizeBench+ServiceImpl
M02_L03:
       cmp       r14,r15
       jne       short M02_L05
       lea       edx,[rbp*2+1]
M02_L04:
       add       edi,edx
       inc       ebp
       cmp       ebp,ebx
       jl        short M02_L03
       jmp       short M02_L01
M02_L05:
       mov       rcx,rsi
       mov       edx,ebp
       mov       r11,7FFA070604E0
       call      qword ptr [r11]
       mov       edx,eax
       jmp       short M02_L04
; Total bytes of code 147
```

