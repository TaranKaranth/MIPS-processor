# 🧠 Logisim 16-bit Processor Design

This project is a custom-built **16-bit MIPS-like processor** implemented in Logisim, as part of a computer architecture course at City University of Hong Kong.

It includes a full processor circuit, instruction set design, and four testing programs compiled into memory images. The processor supports arithmetic, logic, memory, and control flow instructions and is capable of executing basic assembly programs.

---

## 📌 Features

- **16-bit architecture** with separate instruction and data memory
- **8 general-purpose registers**: `$r1` to `$r8`
- **Special register** `$ra` for function call/return
- Supports a custom Instruction Set Architecture (ISA) including:
  - Arithmetic: `add`, `addi`, `neg`, `slt`
  - Logic: `and`, `andi`, `or`, `ori`, `lsl`, `lsr`
  - Memory I/O: `load`, `store`
  - Control flow: `ble`, `jump`, `call`, `rtn`, `reboot`, `halt`
  - Register ops: `li`, `move`

---

## 🛠 Project Structure

```plaintext
logisim-16bit-processor/
├── processor.circ           # Main Logisim processor design
├── Mem-1                    # Memory image for Test Program 1
├── Mem-2                    # Memory image for Test Program 2
├── Mem-3                    # Memory image for Test Program 3
├── Mem-4                    # Memory image for Test Program 4
├── bonus_processor.circ     # (Optional) Bonus pipelined processor
├── Mem-bonus                # (Optional) Memory for bonus pipelined test program
├── README.md                # Project documentation
