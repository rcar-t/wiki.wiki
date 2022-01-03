Get pods 
```
kubectl --context [CONTEXT] -n [NAMESPACE] get
```

Get logs
```
kubectl --context [CONTEXT] -n [NAMESPACE] logs
kubectl --context [CONTEXT] -n [NAMESPACE] logs -f
```

Port forward 
```
kubectl --context [CONTEXT] -n [NAMESPACE] port-forward
```

Execute a pod 
```
kubectl exec -n [NAMESPACE] [POD] -- [COMMAND]
kubectl exec -it -n namespace pod/pod -- sh
```

