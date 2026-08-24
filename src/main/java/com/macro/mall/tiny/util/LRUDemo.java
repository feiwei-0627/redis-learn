package com.macro.mall.tiny.util;


import java.util.HashMap;
import java.util.Map;

/**
 * @program: mall-learning
 * @description: LRU练习
 * @author: feiwei
 * @create: 2026-08-22 15:20
 **/
public class LRUDemo<K, V> {

    private static class Node<K, V>{
        K key;
        V value;
        Node<K, V> prev;
        Node<K, V> next;

        Node(K key, V value){
            this.key = key;
            this.value = value;
        }
    }

    private final int capacity;

    private final Map<K, Node<K, V>> map = new HashMap<>();
    private final Node<K, V> head = new Node<>(null, null);
    private final Node<K, V> tail = new Node<>(null, null);

    public LRUDemo(int capacity){
        this.capacity = capacity;
        head.next = tail;
        tail.prev = head;
    }

    public V get(K key){
        Node<K, V> node = map.get(key);
        if (node == null){
            return null;
        }
        //命中。移到头部
        moveToHead(node);
        return node.value;
    }

    private int size(){return map.size();}

    private void addToHead(Node<K, V> node){
        node.next = head.next;
        node.prev = head;
        head.next.prev = node;
        head.next = node;
    }

    private void removeNode(Node<K, V> node){
        node.next.prev = node.prev;
        node.prev.next = node.next;
    }

    private void moveToHead(Node<K, V> node){
        removeNode(node);
        addToHead(node);
    }

    private void put(K key, V value){
        Node<K, V> node = map.get(key);
        if (node!= null){
            node.value = value;
            moveToHead(node);
            return;
        }
        Node<K, V> newNode = new Node<>(key, value);
        map.put(key, newNode);
        addToHead(newNode);
        if (map.size() > capacity){
            removeTail();
        }

    }

    private void removeTail() {
        Node<K, V> tailNode = tail.prev;
        if (tailNode == head){
            return;
        }
        removeNode(tailNode);
        map.remove(tailNode.key);
    }



}
