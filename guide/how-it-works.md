---
title: How it works
description: A plain explanation of S3 Append Proxy and the words used in the guides.
---
# How it works

## The problem

Cloud storage such as Amazon S3 keeps files safely and in any amount. It works like a shelf of sealed boxes: you can put a box on the shelf, or replace it with a new one. To add one line to a file, you send the whole file again.

Many programs work by adding. A chat adds messages. A shop adds orders. A database adds every change to a list before it does anything else.

## The answer

S3 Append Proxy sits between your software and your cloud storage. You send it only the new part:

1. **Your program sends a new line.**
2. **The proxy saves that line** as a small piece of its own.
3. **The proxy updates a short list** that says which pieces make up the file, and in which order.
4. **You get a receipt** that says where your line is in the file.

When you read the file, the proxy joins the pieces, and you get one complete file.

## Nothing twice, nothing mixed up

Connections drop. So each line carries a name that you choose. If you get no reply, send the same line with the same name again. The proxy recognizes it, saves it once and gives you the same receipt.

When two programs add at the same moment, one goes first and the other follows. Both lines are saved whole.

## Everything else is built on that

A folder, a database or a message stream can all be written as a list of changes: “created a file”, “added a row”, “sent a message”. The proxy keeps that list. A computer that joins later reads the list and has everything.

That is why one small program can run a [shared folder](filesystem.md), [Redis](redis.md), [Kafka](kafka.md) and [more](index.md).

## Words used in the guides

| Word | What it means |
| --- | --- |
| **S3** | Amazon's cloud storage. Many other companies offer storage that works the same way |
| **Bucket** | Your named space in cloud storage, like a top-level folder |
| **Append** | To add to the end of a file |
| **Proxy** | A program in the middle that passes requests on |
| **Append service** | S3 Append Proxy while it is running |
| **Terminal** | The window where you type commands. On a Mac, open the app called Terminal |
| **Server** | A program that waits for requests, or the machine it runs on |
| **Port** | The number after the colon in an address such as `127.0.0.1:8787`. Each server has its own |
| **`127.0.0.1`** | This computer |
| **Token** | A long password that programs send along with each request |
| **SSD** | A fast disk |

Want to see every step in detail? Open the [interactive walkthrough](../pages/).
