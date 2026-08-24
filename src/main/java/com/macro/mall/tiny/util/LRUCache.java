package com.macro.mall.tiny.util;

import java.util.HashMap;
import java.util.Map;

/**
 * 手写 LRU 缓存（面试高频手撕题）
 *
 * <p>LRU = Least Recently Used 最近最少使用。
 * 核心思想：当缓存满时，优先淘汰「最久没被访问」的 key。</p>
 *
 * <p>实现方式：HashMap + 双向链表
 * - HashMap   ：O(1) 定位到某个 key 对应的链表节点
 * - 双向链表   ：维护访问顺序，头 = 最新访问，尾 = 最久未访问
 * - get()     ：命中则把节点移到链表头部（表示最近用过）
 * - put()     ：已存在则更新值并移到头部；不存在则插入头部，超过容量则淘汰尾部</p>
 *
 * <p>为什么用双向链表不用数组？链表删除/移动节点是 O(1)，数组移动是 O(n)。</p>
 *
 * <p>扩展思考（面试加分）：
 * - 线程安全：本实现非线程安全，生产可用 ConcurrentHashMap + 锁，或用
 *   LinkedHashMap 的 removeEldestEntry 覆写（JDK 自带，最简单）
 * - Redis 的缓存淘汰就是 LRU/LFU 的应用场景</p>
 *
 * @author feiwei
 * @create: 2026-08-22
 */
public class  LRUCache<K, V> {

    /** 双向链表节点 */
    private static class Node<K, V> {
        K key;
        V value;
        Node<K, V> prev;
        Node<K, V> next;

        Node(K key, V value) {
            this.key = key;
            this.value = value;
        }
    }

    /** 容量 */
    private final int capacity;
    /** key -> 节点 的映射，实现 O(1) 定位 */
    private final Map<K, Node<K, V>> map = new HashMap<>();
    /** 虚拟头节点（dummy），头部的后一个 node 是最新访问 */
    private final Node<K, V> head = new Node<>(null, null);
    /** 虚拟尾节点（dummy），尾节点的前一个 node 是最久未访问 */
    private final Node<K, V> tail = new Node<>(null, null);

    public LRUCache(int capacity) {
        this.capacity = capacity;
        // 初始化链表：head <-> tail
        head.next = tail;
        tail.prev = head;
    }

    /**
     * 获取 key 对应的值
     * 命中则将该节点移到链表头部（表示最近使用过），没命中返回 null
     */
    public V get(K key) {
        Node<K, V> node = map.get(key);
        if (node == null) {
            return null;
        }
        // 命中：移到头部
        moveToHead(node);
        return node.value;
    }

    /**
     * 写入 key-value
     * 已存在：更新值并移到头部
     * 不存在：插入头部；若超出容量，淘汰最久未访问的尾部节点
     */
    public void put(K key, V value) {
        Node<K, V> node = map.get(key);
        if (node != null) {
            // 更新已存在的节点
            node.value = value;
            moveToHead(node);
            return;
        }
        // 新增节点
        Node<K, V> newNode = new Node<>(key, value);
        map.put(key, newNode);
        addToHead(newNode);
        // 超出容量则淘汰尾部（最久未使用）
        if (map.size() > capacity) {
            removeTail();
        }
    }

    /** 当前缓存大小 */
    public int size() {
        return map.size();
    }

    // ==================== 双向链表操作 ====================

    /** 把节点加到链表头部（最新访问） */
    private void addToHead(Node<K, V> node) {
        node.next = head.next;
        node.prev = head;
        head.next.prev = node;
        head.next = node;
    }

    /** 把节点移到头部 = 先从链表移除，再插入头部 */
    private void moveToHead(Node<K, V> node) {
        removeNode(node);
        addToHead(node);
    }

    /** 从链表中移除节点（不改 map，调用方负责） */
    private void removeNode(Node<K, V> node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
    }

    /** 移除尾部节点（最久未使用）并同步从 map 删除 */
    private void removeTail() {
        Node<K, V> tailNode = tail.prev;
        if (tailNode == head) {
            return; // 空链表
        }
        removeNode(tailNode);
        map.remove(tailNode.key);
    }

    private void add(Node<K,V> node){
        node.next = head.next;
        node.prev = head;
        head.next.prev = node;
        head.next =node;
    }

    private void remove(Node<K,V> node){
        node.next.prev = node.prev;
        node.prev.next = node.next;
    }

    private void moveHead(Node<K,V> node){
        remove(node);
        add(node);
    }
}
